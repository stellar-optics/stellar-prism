package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

// DefaultHAHeartbeat is how often the leader renews its lease when no other
// interval is configured.
//
// Five seconds is a compromise: short enough that a failed leader is
// replaced quickly, long enough that a briefly busy process does not lose
// the lease it is working on.
const DefaultHAHeartbeat = 5 * time.Second

// DefaultHATTL is how long a lease stays valid after its last renewal.
//
// It is three heartbeats. Long enough that a slow renewal does not hand the
// stream to a standby, short enough that a leader which really died is
// replaced within seconds.
const DefaultHATTL = 15 * time.Second

// DefaultHAStandbyPoll is how often a standby asks for the lease when no
// other interval is configured.
//
// The request is a non-blocking lock attempt — a single system call that
// fails at once while the leader is alive — so polling often costs nothing,
// and it is what bounds failover: when the leader process dies the kernel
// drops its lock, and the standby holds the lease within one poll.
const DefaultHAStandbyPoll = 200 * time.Millisecond

// ErrLeaseHeld is returned when the lease is held by another instance.
var ErrLeaseHeld = errors.New("lease: held by another instance")

// LeaseRecord is what the lease file says about its current holder.
//
// Epoch is the fencing token: it increases every time the lease changes
// hands, so a leader that was slow, partitioned or paused can tell that
// somebody else has taken over and step down instead of continuing to emit
// records alongside the new leader.
type LeaseRecord struct {
	// Holder identifies the instance that holds the lease.
	Holder string `json:"holder"`
	// Epoch counts how many times the lease has changed hands.
	Epoch uint64 `json:"epoch"`
	// AcquiredAt is when the holder took the lease.
	AcquiredAt time.Time `json:"acquired_at"`
	// RenewedAt is when the holder last renewed it.
	RenewedAt time.Time `json:"renewed_at"`
	// ExpiresAt is when the lease stops being valid without a renewal.
	ExpiresAt time.Time `json:"expires_at"`
}

// Expired reports whether the lease is no longer valid at now.
func (r LeaseRecord) Expired(now time.Time) bool {
	return !r.ExpiresAt.After(now)
}

// LeaseBackend is the storage seam beneath LeaderElection.
//
// Implementations must guarantee mutual exclusion and monotonically increasing
// epochs across handovers so that a fenced leader can always detect that a
// newer term has started.
type LeaseBackend interface {
	// Acquire attempts to take the lease for holder with the given TTL.
	// It returns (record, true, nil) when this holder now owns the lease, or
	// (LeaseRecord{}, false, nil) when another holder owns a live lease.
	Acquire(ctx context.Context, holder string, ttl time.Duration) (LeaseRecord, bool, error)

	// Renew extends the lease currently held by holder at epoch.
	// It returns (record, true, nil) on success, or (LeaseRecord{}, false, nil)
	// when the lease has been fenced or taken over by a higher epoch.
	Renew(ctx context.Context, holder string, epoch uint64, ttl time.Duration) (LeaseRecord, bool, error)

	// Release relinquishes the lease if currently held by holder at epoch.
	Release(ctx context.Context, holder string, epoch uint64) error

	// Read returns the current lease record, or (LeaseRecord{}, false, nil)
	// when no lease has been created yet.
	Read(ctx context.Context) (LeaseRecord, bool, error)
}

// LeaderElectionOptions configures a LeaderElection.
type LeaderElectionOptions struct {
	// Backend is the lease storage implementation. When nil, a FileLeaseBackend
	// is constructed from Path.
	Backend LeaseBackend
	// Path is the lease file used when Backend is nil. It is the file the
	// advisory lock is taken on, so it must live on a file system that supports
	// locking — a shared NFS mount, for instance, so every instance sees the
	// same lock.
	//
	// The record of who holds the lease lives beside it, in <path>.lease.
	Path string
	// Holder identifies this instance in the lease record. It defaults to
	// the hostname and process id.
	Holder string
	// Heartbeat is how often the leader renews the lease. Zero uses
	// DefaultHAHeartbeat.
	Heartbeat time.Duration
	// StandbyPoll is how often a standby asks for the lease. Zero uses
	// DefaultHAStandbyPoll. It is capped at Heartbeat: a standby never polls
	// less often than the leader renews.
	StandbyPoll time.Duration
	// TTL is how long the lease stays valid without a renewal. Zero uses
	// DefaultHATTL. A TTL shorter than twice the heartbeat would hand the
	// lease away while the leader was still working on it, so it is raised.
	TTL time.Duration
	// Clock is injectable for tests. Defaults to RealClock.
	Clock Clock
	// OnChange, when set, is called whenever this instance gains or loses
	// the lease.
	OnChange func(leader bool)
	// OnError, when set, is called when a lease operation fails.
	OnError func(error)
}

// LeaderElection implements active-passive leader election over a LeaseBackend.
//
// Only the leader streams. A standby keeps asking for the lease and takes
// over when the leader lets it: either by exiting or releasing, or by ceasing
// to renew, which lets the lease expire.
//
// Every backend maintains a monotonically increasing epoch (fencing token).
// When a leader is partitioned and its lease expires, a standby takes over
// with a higher epoch, and the old leader notices on its next renewal that it
// has been fenced and steps down.
//
// The election owns one goroutine, the heartbeat, which renews the lease
// while this instance leads and takes over the lease when it does not.
type LeaderElection struct {
	opts    LeaderElectionOptions
	backend LeaseBackend
	clock   Clock

	// opMu serialises Acquire, Renew and Release operations against backend so
	// state transitions remain ordered while mu stays free during I/O.
	opMu sync.Mutex

	mu     sync.Mutex
	leader bool
	epoch  uint64
	// changed is closed and replaced whenever the leadership state changes,
	// so a waiter can be woken without polling.
	changed chan struct{}

	cancel context.CancelFunc
	done   chan struct{}

	// recordFS is an injectable seam for testing atomic lease record writes
	// under injected write/sync/rename faults. Production code uses osLeaseRecordFS.
	recordFS leaseRecordFS
}

// NewLeaderElection returns an election configured by opts.
//
// When opts.Backend is nil, opts.Path must name a lease file whose directory
// already exists: creating a directory tree behind the operator's back would
// hide a typo in the path until the first attempt to take the lease.
func NewLeaderElection(opts LeaderElectionOptions) (*LeaderElection, error) {
	if opts.Clock == nil {
		opts.Clock = RealClock{}
	}
	backend := opts.Backend
	if backend == nil {
		var err error
		backend, err = NewFileLeaseBackend(opts.Path, opts.Clock)
		if err != nil {
			return nil, err
		}
	}
	if opts.Heartbeat <= 0 {
		opts.Heartbeat = DefaultHAHeartbeat
	}
	if opts.TTL <= 0 {
		opts.TTL = DefaultHATTL
	}
	if opts.StandbyPoll <= 0 {
		opts.StandbyPoll = DefaultHAStandbyPoll
	}
	if opts.StandbyPoll > opts.Heartbeat {
		opts.StandbyPoll = opts.Heartbeat
	}
	if opts.TTL < 2*opts.Heartbeat {
		// A lease that expires before the leader could renew it would be
		// handed away while the leader was still working on it.
		opts.TTL = 2 * opts.Heartbeat
	}
	if opts.Holder == "" {
		opts.Holder = defaultHolderID()
	}
	e := &LeaderElection{
		opts:     opts,
		backend:  backend,
		clock:    opts.Clock,
		changed:  make(chan struct{}),
		recordFS: osLeaseRecordFS{},
	}
	if fb, ok := backend.(*FileLeaseBackend); ok {
		fb.recordFS = &e.recordFS
		fb.defaultTTL = opts.TTL
	}
	return e, nil
}

// defaultHolderID names this instance in the lease record.
func defaultHolderID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "prism"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

// Path returns the lease file the election locks.
func (e *LeaderElection) Path() string { return e.opts.Path }

// StandbyPoll returns how often a standby asks for the lease.
func (e *LeaderElection) StandbyPoll() time.Duration { return e.opts.StandbyPoll }

// Holder returns the instance identity written into the lease record.
func (e *LeaderElection) Holder() string { return e.opts.Holder }

// Start begins the heartbeat and returns immediately.
//
// The heartbeat renews the lease while this instance leads, and tries to
// take it when it does not. Starting an election twice is an error.
func (e *LeaderElection) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	e.mu.Lock()
	if e.done != nil {
		e.mu.Unlock()
		return errors.New("leader election: already started")
	}
	loopCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.done = make(chan struct{})
	done := e.done
	e.mu.Unlock()

	go func() {
		defer close(done)
		e.heartbeat(loopCtx)
	}()
	return nil
}

// Close stops the heartbeat and gives up the lease.
//
// It is safe to call more than once, and safe on an election that was never
// started. Releasing the lease marks it expired, so a standby can take over
// immediately instead of waiting for the TTL.
func (e *LeaderElection) Close() error {
	e.mu.Lock()
	cancel := e.cancel
	done := e.done
	e.cancel = nil
	e.done = nil
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	err := e.Release(context.Background())
	if closer, ok := e.backend.(io.Closer); ok {
		err = errors.Join(err, closer.Close())
	}
	return err
}

// heartbeat renews the lease, or takes it, until the context is cancelled.
//
// The leader renews every Heartbeat. A standby runs a non-blocking poll loop
// at the faster StandbyPoll interval: each pass is one lock attempt that
// fails immediately while the leader lives, so the standby never blocks on
// the lock, stays responsive to cancellation, and takes the lease within one
// poll of the leader's lock being released.
func (e *LeaderElection) heartbeat(ctx context.Context) {
	for {
		wait := e.opts.StandbyPoll
		if e.IsLeader() {
			wait = e.opts.Heartbeat
			renewed, err := e.Renew(ctx)
			if err != nil {
				e.reportError(err)
			}
			if !renewed {
				// The lease was taken from us: another instance is the
				// leader now, and this one is a standby again.
				e.reportError(errLeaseFenced)
			}
		} else {
			acquired, err := e.Acquire(ctx)
			if err != nil {
				e.reportError(err)
			}
			if acquired {
				// Leading now: the next pass is a renewal.
				wait = e.opts.Heartbeat
			}
		}

		if err := e.clock.Sleep(ctx, wait); err != nil {
			return
		}
	}
}

// IsLeader reports whether this instance currently holds the lease.
func (e *LeaderElection) IsLeader() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.leader
}

// Epoch returns the epoch of the term this instance holds, or zero when it
// holds none.
//
// The epoch is the fencing token: it increases every time the lease changes
// hands, so a caller can tell that it is leading a different term than it
// was before, and that whatever it was doing belongs to a term that has
// ended.
func (e *LeaderElection) Epoch() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch
}

// Record returns the current lease record from the backend.
//
// The second result is false when no lease has been taken yet.
func (e *LeaderElection) Record() (LeaseRecord, bool) {
	record, ok, err := e.backend.Read(context.Background())
	if err != nil || !ok || record.Holder == "" {
		return LeaseRecord{}, false
	}
	return record, true
}

// Acquire tries to take the lease.
//
// It returns true when this instance is the leader, and false when another
// instance holds a live lease.
func (e *LeaderElection) Acquire(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	e.opMu.Lock()
	defer e.opMu.Unlock()

	if e.IsLeader() {
		return true, nil
	}

	record, acquired, err := e.backend.Acquire(ctx, e.opts.Holder, e.opts.TTL)
	if err != nil || !acquired {
		return false, err
	}

	e.mu.Lock()
	e.epoch = record.Epoch
	changed := e.setLeaderLocked(true)
	e.mu.Unlock()

	if changed {
		e.notify(true)
	}
	return true, nil
}

// Renew extends the lease.
//
// It returns false when the lease was taken from this instance, which
// happens when a standby fenced it while it was not renewing.
func (e *LeaderElection) Renew(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	e.opMu.Lock()
	defer e.opMu.Unlock()

	e.mu.Lock()
	if !e.leader {
		e.mu.Unlock()
		return false, nil
	}
	epoch := e.epoch
	e.mu.Unlock()

	_, renewed, err := e.backend.Renew(ctx, e.opts.Holder, epoch, e.opts.TTL)
	if err != nil {
		return false, err
	}
	if !renewed {
		releaseErr := e.backend.Release(ctx, e.opts.Holder, epoch)
		e.mu.Lock()
		changed := e.setLeaderLocked(false)
		e.epoch = 0
		e.mu.Unlock()
		if changed {
			e.notify(false)
		}
		if releaseErr != nil {
			e.reportError(releaseErr)
		}
		return false, nil
	}
	return true, nil
}

// Release gives up the lease.
//
// The lease is marked expired/released so a standby can take over at once
// rather than waiting for the TTL.
func (e *LeaderElection) Release(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	e.opMu.Lock()
	defer e.opMu.Unlock()

	e.mu.Lock()
	if !e.leader {
		e.mu.Unlock()
		return nil
	}
	epoch := e.epoch
	e.mu.Unlock()

	err := e.backend.Release(ctx, e.opts.Holder, epoch)
	e.mu.Lock()
	changed := e.setLeaderLocked(false)
	e.epoch = 0
	e.mu.Unlock()
	if changed {
		e.notify(false)
	}
	return err
}

// Ensure blocks until this instance holds the lease.
//
// It returns false when the context ends first, which is how a standby
// learns that it is being asked to stop. When no heartbeat is running the
// call acquires the lease itself and keeps asking for it, so a caller that
// never started the election still makes progress.
func (e *LeaderElection) Ensure(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		e.mu.Lock()
		leader := e.leader
		changed := e.changed
		started := e.done != nil
		e.mu.Unlock()

		if leader {
			return true, nil
		}
		if !started {
			// Nothing is renewing the lease on this instance's behalf,
			// so the waiting is ours to do: ask for the lease, and ask
			// again until it is free.
			acquired, err := e.Acquire(ctx)
			if err != nil {
				if ctx.Err() != nil {
					// The caller stopped asking between two polls; that
					// is the same answer as a wait that was cut short.
					return false, nil //nolint:nilerr // the wait ended because the caller stopped asking
				}
				return false, err
			}
			if acquired {
				return true, nil
			}
			if err := e.clock.Sleep(ctx, e.opts.StandbyPoll); err != nil {
				return false, nil //nolint:nilerr // the wait ended because the caller stopped asking
			}
			continue
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return false, nil
		}
	}
}

// setLeaderLocked updates the leadership flag and reports whether it
// changed. The caller holds the lock.
func (e *LeaderElection) setLeaderLocked(leader bool) bool {
	if e.leader == leader {
		return false
	}
	e.leader = leader
	e.signalLocked()
	return true
}

// signalLocked wakes the waiters. The caller holds the lock.
func (e *LeaderElection) signalLocked() {
	close(e.changed)
	e.changed = make(chan struct{})
}

// notify tells the caller about a change of leadership.
func (e *LeaderElection) notify(leader bool) {
	if e.opts.OnChange != nil {
		e.opts.OnChange(leader)
	}
}

// reportError tells the caller about a lease failure.
func (e *LeaderElection) reportError(err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	if e.opts.OnError != nil {
		e.opts.OnError(err)
	}
}

// errLeaseFenced reports that the lease was taken from this instance.
var errLeaseFenced = errors.New("lease: fenced by a newer epoch")

// FileLeaseBackend implements LeaseBackend using an advisory file lock paired
// with a JSON lease record (<path>.lease).
type FileLeaseBackend struct {
	path       string
	clock      Clock
	defaultTTL time.Duration
	recordFS   *leaseRecordFS

	mu   sync.Mutex
	term *os.File
}

// NewFileLeaseBackend returns a file-backed LeaseBackend at path.
// The parent directory of path must already exist.
func NewFileLeaseBackend(path string, clock Clock) (*FileLeaseBackend, error) {
	if path == "" {
		return nil, errors.New("leader election: a lease file path is required")
	}
	dir := filepath.Dir(path)
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("leader election directory %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("leader election directory %s is not a directory", dir)
	}
	if clock == nil {
		clock = RealClock{}
	}
	return &FileLeaseBackend{
		path:  path,
		clock: clock,
	}, nil
}

// Acquire takes the advisory file lock and publishes a new lease record with
// an incremented epoch. If another process holds the lock and its lease has
// expired, Acquire fences it by advancing the epoch in the lease record.
func (b *FileLeaseBackend) Acquire(ctx context.Context, holder string, ttl time.Duration) (LeaseRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return LeaseRecord{}, false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	term, err := openLeaseFile(b.path)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if err := lockFile(term, true, false); err != nil {
		_ = term.Close()
		if !errors.Is(err, ErrLeaseHeld) {
			return LeaseRecord{}, false, err
		}
		_, claimErr := b.claimExpiredLease(holder, ttl)
		return LeaseRecord{}, false, claimErr
	}

	record, err := b.publishRecord(holder, ttl)
	if err != nil {
		unlockErr := unlockFile(term)
		closeErr := term.Close()
		if errors.Is(err, ErrLeaseHeld) {
			return LeaseRecord{}, false, errors.Join(unlockErr, closeErr)
		}
		return LeaseRecord{}, false, errors.Join(err, unlockErr, closeErr)
	}
	b.term = term
	return record, true, nil
}

// Renew extends the lease record if no higher epoch has fenced it.
func (b *FileLeaseBackend) Renew(ctx context.Context, holder string, epoch uint64, ttl time.Duration) (LeaseRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return LeaseRecord{}, false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.clock.Now()
	rec, err := b.withRecordLock(func() (LeaseRecord, error) {
		current, _, err := b.readRecordLocked(ttl)
		if err != nil {
			return LeaseRecord{}, err
		}
		if current.Epoch > epoch {
			return LeaseRecord{}, errLeaseFenced
		}
		renewed := LeaseRecord{
			Holder:     holder,
			Epoch:      epoch,
			AcquiredAt: current.AcquiredAt,
			RenewedAt:  now,
			ExpiresAt:  now.Add(ttl),
		}
		if err := b.writeRecordLocked(renewed); err != nil {
			return LeaseRecord{}, err
		}
		return renewed, nil
	})
	if errors.Is(err, errLeaseFenced) {
		return LeaseRecord{}, false, nil
	}
	if err != nil {
		return LeaseRecord{}, false, err
	}
	return rec, true, nil
}

// Release marks the lease expired (unless already fenced) and releases the
// advisory file lock.
func (b *FileLeaseBackend) Release(_ context.Context, _ string, epoch uint64) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.term == nil {
		return nil
	}
	var errs []error
	_, err := b.withRecordLock(func() (LeaseRecord, error) {
		current, _, err := b.readRecordLocked(b.defaultTTL)
		if err != nil {
			return LeaseRecord{}, err
		}
		if current.Epoch <= epoch {
			expired := current
			expired.ExpiresAt = b.clock.Now()
			if err := b.writeRecordLocked(expired); err != nil {
				return LeaseRecord{}, err
			}
			return expired, nil
		}
		return current, nil
	})
	errs = append(errs, err)
	errs = append(errs, unlockFile(b.term))
	errs = append(errs, b.term.Close())
	b.term = nil
	return errors.Join(errs...)
}

// Read returns the current lease record from disk.
func (b *FileLeaseBackend) Read(_ context.Context) (LeaseRecord, bool, error) {
	record, err := b.withRecordLock(func() (LeaseRecord, error) {
		rec, unknown, err := b.readRecordLocked(b.defaultTTL)
		if err != nil || unknown {
			return LeaseRecord{}, err
		}
		return rec, nil
	})
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if record.Holder == "" {
		return LeaseRecord{}, false, nil
	}
	return record, true, nil
}

// claimExpiredLease fences an expired lease and reports whether it did.
func (b *FileLeaseBackend) claimExpiredLease(holder string, ttl time.Duration) (bool, error) {
	now := b.clock.Now()
	claimed := false
	_, err := b.withRecordLock(func() (LeaseRecord, error) {
		current, _, err := b.readRecordLocked(ttl)
		if err != nil {
			return LeaseRecord{}, err
		}
		if !current.Expired(now) {
			return current, nil
		}
		next := LeaseRecord{
			Holder:     holder,
			Epoch:      current.Epoch + 1,
			AcquiredAt: now,
			RenewedAt:  now,
			ExpiresAt:  now.Add(ttl),
		}
		if err := b.writeRecordLocked(next); err != nil {
			return LeaseRecord{}, err
		}
		claimed = true
		return next, nil
	})
	if err != nil {
		return false, err
	}
	return claimed, nil
}

// publishRecord writes the lease record for a new term and returns it.
// If an existing record on disk is unparseable (e.g. truncated mid-write),
// takeover is withheld until one full TTL has elapsed since its mtime.
func (b *FileLeaseBackend) publishRecord(holder string, ttl time.Duration) (LeaseRecord, error) {
	now := b.clock.Now()
	return b.withRecordLock(func() (LeaseRecord, error) {
		current, unknown, err := b.readRecordLocked(ttl)
		if err != nil {
			return LeaseRecord{}, err
		}
		if unknown && !current.Expired(now) {
			return LeaseRecord{}, ErrLeaseHeld
		}
		next := LeaseRecord{
			Holder:     holder,
			Epoch:      current.Epoch + 1,
			AcquiredAt: now,
			RenewedAt:  now,
			ExpiresAt:  now.Add(ttl),
		}
		if err := b.writeRecordLocked(next); err != nil {
			return LeaseRecord{}, err
		}
		return next, nil
	})
}

// leaseRecordPath returns the path of the record that sits beside the lease
// file.
func leaseRecordPath(path string) string { return path + ".lease" }

// leaseRecordLockPath returns the path of the advisory lock file that
// serializes reads and atomic renames of the lease record. Keeping the lock on
// a separate file ensures atomic renames over leaseRecordPath never unlink the
// locked inode and never create a zero-length record file before the first write.
func leaseRecordLockPath(path string) string { return path + ".lease.lock" }

// openLeaseFile opens the file the advisory lock is taken on.
func openLeaseFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening lease file %s: %w", path, err)
	}
	return f, nil
}

// withRecordLock runs fn while holding the lock on the lease record.
//
// The record is a separate file from the lock, so a standby can read the
// holder and its expiry while the leader holds the term.
func (b *FileLeaseBackend) withRecordLock(fn func() (LeaseRecord, error)) (record LeaseRecord, err error) {
	lockPath := leaseRecordLockPath(b.path)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return LeaseRecord{}, fmt.Errorf("opening lease record lock %s: %w", lockPath, err)
	}
	defer func() {
		err = errors.Join(err, unlockFile(f), f.Close())
	}()

	if err := lockFile(f, true, true); err != nil {
		return LeaseRecord{}, err
	}
	return fn()
}

// readRecordLocked reads the lease record. The caller holds the record lock.
// If the record file exists but is empty or cannot be parsed as JSON, it is
// treated as "unknown" (second return value true) with an expiry of file mtime
// plus one full TTL, rather than immediately expired.
func (b *FileLeaseBackend) readRecordLocked(ttl time.Duration) (LeaseRecord, bool, error) {
	path := leaseRecordPath(b.path)
	bBytes, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return LeaseRecord{}, false, nil
		}
		return LeaseRecord{}, false, fmt.Errorf("reading lease record %s: %w", path, err)
	}
	if len(bBytes) > 0 {
		var record LeaseRecord
		if err := json.Unmarshal(bBytes, &record); err == nil {
			return record, false, nil
		}
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return LeaseRecord{}, false, nil
		}
		return LeaseRecord{}, false, fmt.Errorf("stat lease record %s: %w", path, statErr)
	}
	if ttl <= 0 {
		ttl = DefaultHATTL
	}
	return LeaseRecord{ExpiresAt: info.ModTime().Add(ttl)}, true, nil
}

// leaseRecordFile is the minimal file interface needed by atomic lease record
// writes so tests can inject write/sync/close faults.
type leaseRecordFile interface {
	Name() string
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// leaseRecordFS abstracts the filesystem operations used to atomically replace
// a lease record file.
type leaseRecordFS interface {
	CreateTemp(dir, pattern string) (leaseRecordFile, error)
	Rename(oldpath, newpath string) error
	Remove(name string) error
	SyncDir(dir string) error
}

type osLeaseRecordFS struct{}

func (osLeaseRecordFS) CreateTemp(dir, pattern string) (leaseRecordFile, error) {
	return os.CreateTemp(dir, pattern)
}

func (osLeaseRecordFS) Rename(oldpath, newpath string) error {
	if runtime.GOOS == "windows" {
		_ = os.Remove(newpath)
	}
	return os.Rename(oldpath, newpath)
}

func (osLeaseRecordFS) Remove(name string) error {
	return os.Remove(name)
}

func (osLeaseRecordFS) SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("opening lease directory %s: %w", dir, err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}

// writeRecordLocked atomically writes the lease record via a synced temporary
// file in the same directory, rename, and directory fsync. The caller holds
// the record lock.
func (b *FileLeaseBackend) writeRecordLocked(record LeaseRecord) error {
	path := leaseRecordPath(b.path)
	bBytes, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encoding lease record: %w", err)
	}
	bBytes = append(bBytes, '\n')

	var fs leaseRecordFS = osLeaseRecordFS{}
	if b.recordFS != nil && *b.recordFS != nil {
		fs = *b.recordFS
	}

	dir := filepath.Dir(path)
	tmp, err := fs.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("creating temp lease record %s: %w", path, err)
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = fs.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(bBytes); err != nil {
		closeErr := tmp.Close()
		return errors.Join(fmt.Errorf("writing lease record %s: %w", tmpName, err), closeErr)
	}
	if err := tmp.Sync(); err != nil {
		closeErr := tmp.Close()
		return errors.Join(fmt.Errorf("syncing lease record %s: %w", tmpName, err), closeErr)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing lease record %s: %w", tmpName, err)
	}
	if err := fs.Rename(tmpName, path); err != nil {
		return fmt.Errorf("renaming lease record %s: %w", path, err)
	}
	tmpName = ""
	if err := fs.SyncDir(dir); err != nil {
		return fmt.Errorf("syncing lease directory %s: %w", dir, err)
	}
	return nil
}
