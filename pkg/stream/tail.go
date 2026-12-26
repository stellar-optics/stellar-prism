package stream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// DefaultPollInterval is roughly one Stellar ledger close. Polling faster
// than ledgers close only burns request quota.
const DefaultPollInterval = 5 * time.Second

// Stats records what a tail run did, for diagnostics and for tests to assert
// on.
type Stats struct {
	// Emitted counts records handed to the Sink.
	Emitted int
	// Filtered counts records rejected by a configured client-side filter.
	Filtered int
	// Duplicates counts records the server re-sent that were suppressed.
	// A non-zero value after a reconnect is expected and healthy.
	Duplicates int
	// Fetches counts successful upstream calls.
	Fetches int
	// Retries counts fetches that failed and were retried.
	Retries int
	// Gaps counts retention gaps the stream detected.
	Gaps int
	// Recovered counts gaps the stream skipped past under GapResume.
	Recovered int
	// Backfilled counts records recovered from a history archive under
	// GapArchive.
	Backfilled int
	// Sampled counts records dropped by deterministic sampling.
	Sampled int
	// RateLimited counts records dropped by the token bucket rate limiter.
	RateLimited int
	// Rewinds counts how many times the stream stepped back to replay records.
	Rewinds int
	// EndReached reports that the run stopped because it reached its
	// UntilLedger or UntilTime bound: the requested range was exhausted. A
	// run that stopped for any other reason (caught up with the network
	// without Follow, hit Limit, or was cancelled) leaves it false, so a
	// caller can tell a finished range from one cut short.
	EndReached bool
	// LastLedger is the last ledger the stream processed, or zero before the
	// first record.
	LastLedger uint32
}

// Page describes the progress of one page that was emitted in full.
//
// It carries the position a later run could resume from, which is what makes
// a durable cursor possible without the tailer knowing anything about
// storage.
type Page struct {
	// Source names the stream that produced the page.
	Source string
	// Cursor is the position to resume from after this page. It is empty
	// when the source offers no further position.
	Cursor string
	// Ledger is the ledger the cursor refers to, or zero when the source
	// cannot say.
	Ledger uint32
	// Records counts the records emitted in the page.
	Records int
}

// Options configures a Tailer.
type Options struct {
	// Follow keeps the stream open, polling for new records. When false the
	// tailer drains what is already available and returns.
	Follow bool
	// Limit stops the stream after this many records. Zero means unlimited.
	Limit int
	// UntilLedger stops after this ledger is processed. The bound is
	// inclusive: records in ledger UntilLedger are emitted, the first record
	// past it ends the run. Zero disables. See Stats.EndReached.
	UntilLedger uint32
	// UntilTime stops after the close-time boundary. The bound is inclusive:
	// a record whose ledger closed exactly at UntilTime is emitted, the
	// first one that closed after it ends the run. Zero disables. See
	// Stats.EndReached.
	UntilTime time.Time
	// Filter runs before the sink. Rejected records still advance the source
	// cursor, but do not count toward Limit or Emitted.
	Filter RecordFilter
	// PollInterval is the wait between polls once caught up.
	PollInterval time.Duration
	// Backoff governs retry delays after a failed fetch.
	Backoff Backoff
	// MaxRetries bounds consecutive failed fetches before giving up. Zero
	// means retry indefinitely, which is usually what a long-running tail
	// wants.
	MaxRetries int
	// Adaptive switches the follow loop's poll wait to the adaptive poller in
	// backoff.go, which tunes the interval from how many new ledgers close
	// during each wait instead of holding PollInterval fixed. With it on,
	// PollInterval is not consulted; the bounds below are.
	Adaptive bool
	// AdaptiveMin and AdaptiveMax bound the tuned interval. Zero values fall
	// back to DefaultAdaptiveMinPoll and DefaultAdaptiveMaxPoll, and a Max
	// below Min is pulled back up, so out-of-range configuration degrades to
	// clamping rather than failing the stream mid-flight.
	AdaptiveMin time.Duration
	// AdaptiveMax is the longest interval the poller may take.
	AdaptiveMax time.Duration
	// Clock is injectable for tests. Defaults to RealClock.
	Clock Clock
	// StartCursor resumes the stream from a position an earlier run
	// recorded. The empty value means "start where the Source was
	// configured to start".
	//
	// A resumed stream is gap-checked like any other, because the cursor is
	// a real position and the server may have pruned past it.
	StartCursor string
	// OnRetry, when set, is called before each backoff wait so the CLI can
	// tell the user what is happening rather than appearing to hang.
	OnRetry func(attempt int, delay time.Duration, err error)
	// MaxRetryAfter caps server-supplied Retry-After delays when non-zero.
	MaxRetryAfter time.Duration
	// OnRateLimitWait, when set, is called whenever a Retry-After wait is
	// applied before retrying a rate-limited request.
	OnRateLimitWait func(delay time.Duration)
	// Store, when set, persists the stream position so a later run resumes
	// where this one stopped. Nil — the default — keeps the position in
	// memory only, which is exactly the behaviour prism had before durable
	// cursors existed.
	Store CursorStore
	// StoreKey names the row the position is saved under. Empty means the
	// Source's name; set it when one Source name covers several distinct
	// queries, or two streams would resume from each other's position.
	StoreKey string
	// CheckpointMode selects when the position is committed to Store and
	// State: CheckpointModeRecord (after every record),
	// CheckpointModePage (after every page, the default when empty) or
	// CheckpointModeLedger (also at every ledger boundary inside a page).
	// See the Tailer documentation for what each mode replays after a
	// crash.
	CheckpointMode string
	// CheckpointInterval bounds how long emitted progress may wait for a
	// flush-aligned checkpoint. Zero uses DefaultCheckpointInterval.
	CheckpointInterval time.Duration
	// CheckpointBatch groups ledger-boundary checkpoints in
	// CheckpointModeLedger. A ledger that completes less than
	// CheckpointBatch after the last checkpoint is not committed on its
	// own; the next boundary once the window has passed (or the end of the
	// page) commits it together with the ledgers after it, with one flush
	// and one write of the state. That bounds the fsync rate of a backfill
	// that crosses many ledgers per second, at the price of replaying at
	// most one window of ledgers after a crash. Zero commits every ledger
	// boundary on its own. The other modes ignore it.
	CheckpointBatch time.Duration

	// GapStrategy selects what to do when the server has pruned records.
	// The empty value means GapFail.
	GapStrategy GapStrategy
	// MaxGapRecoveries bounds how many times GapResume may skip ahead. Zero
	// means no bound.
	MaxGapRecoveries int
	// GapArchive is the history archive provider used when GapStrategy is
	// archive. The provider's records are emitted before live RPC polling
	// resumes at the oldest retained ledger.
	GapArchive *ArchiveGapRecoveryProvider
	// OnGap, when set, is called for every detected gap.
	OnGap func(GapEvent)
	// Process transforms a complete ledger's records before they are emitted.
	// It is used by derived streams such as footprint conflict detection.
	Process func([]Record) ([]Record, error)
	// OnPage, when set, is called after every page that was emitted in
	// full, with the position to resume from.
	//
	// A page that was only partly emitted — because the limit was reached
	// or the sink failed — does not produce a callback, so a recorded
	// position always refers to records that were actually delivered.
	OnPage func(Page)
	// OnProgress, when set, is called after every successful fetch with
	// how far the stream has got and how far the server has got. It is
	// what the health endpoints report stream lag from.
	OnProgress func(Progress)
	// OnFetchLatency, when set, observes how long every fetch attempt took,
	// including failures. It lets the CLI publish an RPC latency histogram
	// without wrapping the client.
	OnFetchLatency func(time.Duration)
	// Leader, when set, gates the stream on a distributed lease: the
	// tailer only fetches while this instance holds the lease, so a
	// standby never emits records the leader is already emitting.
	//
	// A nil Leader leaves the stream ungated, which is what a single
	// instance wants.
	Leader *LeaderElection
	// BackfillWorkers is the number of concurrent backfill workers. When > 1,
	// Tailer uses ResequenceBuffer to emit out-of-order worker pages in
	// strictly monotonic ledger order.
	BackfillWorkers int
	// ResequenceWindow bounds how many ledgers ahead ResequenceBuffer may
	// buffer before flagging a missing ledger. Zero uses
	// DefaultMaxResequenceWindow.
	ResequenceWindow uint32
	// LeaderResume, when set, is called when this instance takes the
	// lease and returns the cursor to resume from. It is how a standby
	// picks up the work the previous leader committed rather than
	// starting from wherever its own fetch cursor had reached.
	//
	// An empty cursor means "keep the current position".
	LeaderResume func(ctx context.Context) (string, error)
	// DrainTimeout bounds how long the final flush may take when the run
	// stops.
	//
	// It is the grace period an orchestrator gives the process before it
	// kills it, so a flush that overruns it is abandoned rather than
	// waited out. Zero means the flush is waited for as long as it takes.
	DrainTimeout time.Duration
	// State, when set, makes the stream position durable. It is saved after
	// every successfully emitted record and restored when Run starts, so a
	// restarted process resumes where the previous one stopped instead of
	// re-emitting from its original start. Nil (the default) keeps the
	// position in memory only. *StateFile is the file-backed implementation.
	State StateStore
	// DedupWindow, when set together with State, is saved with every state
	// checkpoint and reloaded when Run starts and whenever this instance
	// takes over leadership. It is the window a DedupSink filters through
	// (DedupSink.Window): without it the window starts empty after a restart
	// or failover, and records replayed from just before the checkpoint are
	// emitted a second time.
	//
	// The window is persisted after the sink has flushed, together with the
	// position, so it never names a record that was not delivered.
	DedupWindow *Dedup
	// DedupPersist bounds how many of DedupWindow's most recent keys each
	// checkpoint stores, which bounds the storage the window adds to the
	// state. Zero persists nothing; DefaultDedupPersist is the CLI default.
	DedupPersist int
	// Rewind coordinates stepping back to replay records.
	//
	// The tailer applies a pending request before its next fetch: the source
	// is repositioned, the cursor is cleared and the de-duplication mark is
	// reset, so the records in between are emitted again. That is deliberate
	// reprocessing, and it is the only way a stream re-emits a record within
	// a single run.
	Rewind *RewindController
	// OnRewind, when set, is called after a rewind has been applied.
	OnRewind func(RewindTarget)
	// WAL, when set, journals each ready page to disk before sink delivery,
	// flushes the sink, and durably commits the journal afterwards. On startup
	// any uncommitted page left behind by a crash is replayed before fetching
	// new pages.
	WAL *WAL
}

// StateStore is the seam durable cursors plug into: it holds the stream's
// resumable position, and the tailer reads it once at startup and writes it
// after each successful emit. *StateFile is the file-backed implementation;
// tests substitute fakes to exercise failure paths.
//
// Implementations must treat Save as synchronous and durable when it
// returns nil: the delivery guarantee across restarts rests on the position
// being on disk before the tailer advances past it.
type StateStore interface {
	// Load returns the persisted position, or the zero State when nothing
	// has been persisted yet.
	Load() (State, error)
	// Save replaces the persisted position.
	Save(st State) error
}

// Tx is a transactional context for emitting records within a batch.
type Tx interface {
	// Emit writes a single record. It is valid only between BeginBatch and
	// CommitWithCursor.
	Emit(r Record) error
	// CommitWithCursor commits the batch and persist the cursor atomically.
	// After this returns, the cursor is durable and the next run resumes
	// from this position.
	CommitWithCursor(ctx context.Context, cursor CursorState) error
}

// TransactionalSink is a sink that supports transactional writing with cursor
// commitment. When the tailer sees a TransactionalSink, it skips the separate
// cursor store and resumes from the sink's committed cursor, enabling exactly-once
// delivery when the sink and cursor store point at the same database.
//
// The tailer calls BeginBatch to start a transaction, emits records through
// Tx.Emit, and then calls Tx.CommitWithCursor to atomically commit the batch
// and persist the cursor position.
type TransactionalSink interface {
	// BeginBatch starts a new transaction batch. The returned Tx must be used
	// for all Emit calls until CommitWithCursor is called.
	BeginBatch(ctx context.Context) (Tx, error)
}

// Progress reports how far a stream has got relative to the server's head.
//
// The difference between the two is the stream's lag: how many ledgers have
// closed that the stream has not scanned and delivered yet.
type Progress struct {
	// CurrentLedger is the newest ledger the stream has scanned and delivered through.
	CurrentLedger uint32
	// LastEmittedLedger is the newest ledger from which a record was actually
	// emitted, for diagnostics. Zero until a record has been emitted.
	LastEmittedLedger uint32
	// LatestLedger is the newest ledger the server has.
	LatestLedger uint32
}

// Lag reports how many ledgers the stream is behind the server.
func (p Progress) Lag() uint32 {
	if p.LatestLedger <= p.CurrentLedger {
		return 0
	}
	return p.LatestLedger - p.CurrentLedger
}

// Tailer drives a Source, emitting records to a Sink.
//
// # Delivery guarantee
//
// A Tailer provides at-least-once delivery with in-process de-duplication,
// and explicit gap detection. Concretely:
//
//   - No duplicates within a run. Cursor paging is exact, and every record is
//     checked against the highest ID already emitted, so a page replayed after
//     a reconnect is suppressed.
//
//   - No silent gaps, ever. A failed fetch is retried with the cursor
//     unchanged, so nothing is skipped by a dropped connection. The one way
//     records can genuinely be lost is falling behind the server's retention
//     window, and that is detected against the server-reported oldest ledger
//     and returned as a *GapError rather than passed over.
//
//   - Not exactly-once across restarts. The tailer cannot atomically emit a
//     record and commit its cursor, so a process killed between the two will
//     re-emit on restart. When Options.Store or Options.State is set, the
//     window narrows to what was delivered since the last checkpoint (see
//     Checkpoint mode below), and the restored high-water mark suppresses
//     replays. Options.StartCursor and Options.OnPage checkpoint fully
//     delivered pages; pages still held by the reorder buffer may be
//     replayed. True exactly-once would need a transaction spanning the sink
//     and the cursor store, which a CLI writing to stdout cannot have;
//     consumers that care should still key off Record.ID.
//
// # Checkpoint mode
//
// A checkpoint flushes the sink and then commits the position to
// Options.Store and Options.State, so a committed position never covers a
// record that was only buffered. Options.CheckpointMode (--checkpoint)
// selects when checkpoints happen, and so how much a crash replays:
//
//   - CheckpointModePage ("page", the default): after every fully emitted
//     page, and at least every CheckpointInterval while a page is being
//     emitted. A crash replays what was delivered since then, which can be
//     most of a page.
//
//   - CheckpointModeLedger ("ledger"): as "page", and also at every ledger
//     boundary inside a page. Records arrive in ID order, so a record from
//     a later ledger proves that every record of the ledger before it has
//     been delivered; the tailer checkpoints just before delivering it. A
//     crash then replays at most the ledger in progress, plus the ledgers
//     grouped into the current CheckpointBatch window.
//
//   - CheckpointModeRecord ("record"): after every delivered record. The
//     smallest replay, at the cost of a flush and a state write per record.
//
// A sink that implements ImmediateCheckpointer is checkpointed after every
// record whatever the mode, because its Emit is already durable.
type Tailer struct {
	src  Source
	sink Sink
	opts Options

	// cursor is the position to resume from. Empty means "start where the
	// Source was configured to start".
	cursor string
	// lastID is the highest record ID emitted so far. Because IDs are
	// fixed-width and zero-padded, a plain string comparison orders them
	// correctly, which is what makes de-duplication a single comparison.
	lastID string
	// lastLedger is the ledger of the most recently emitted record. It is
	// the fallback anchor for a rewind when the cursor cannot be read.
	lastLedger uint32
	lastTime   time.Time
	// rewoundTo is the ledger the last rewind landed on. It is what makes a
	// rewind that reached past the server's retention window detectable.
	rewoundTo uint32

	// persisted is the last position successfully written to the Store, and
	// persistedOK records whether anything has been written or restored yet.
	// Re-writing an unchanged position would turn every idle poll of a
	// caught-up follow into a transaction for nothing.
	persisted   CursorState
	persistedOK bool

	stats    Stats
	recovery GapRecovery
	reorder  *ReorderBuffer
	reseq    *ResequenceBuffer
	// Checkpoints wait until all records through their page have left the
	// reorder buffer and reached the sink. The fetch cursor can run ahead.
	pages           []pendingPage
	deliveredCursor string

	// adaptive is non-nil only when Options.Adaptive is set, and then drives
	// the wait between polls instead of the fixed interval.
	adaptive *AdaptivePoller
	// closeEst is set alongside adaptive and, once the source reports a
	// head, schedules each poll for the predicted next ledger close.
	closeEst *LedgerCloseEstimator
	// lastFetchAt is when the most recent successful fetch returned.
	lastFetchAt time.Time
	// latestSeen tracks the head the previous poll reported, so the adaptive
	// poller can count how many ledgers closed during each wait.
	latestSeen uint32
	// scannedLedger is the newest ledger the stream has scanned through.
	scannedLedger uint32
	// currentLedger is the newest ledger the stream has scanned and delivered
	// through (capped below any records still held in the reorder buffer),
	// which is what the lag reported to the health endpoints is measured from.
	currentLedger uint32
	// lastEmittedLedger is the newest ledger from which a record was emitted.
	lastEmittedLedger uint32
	// leading records that this instance holds the lease, so a change of
	// leadership can be told from an ordinary poll.
	leading bool
	// leaderEpoch is the lease epoch this instance led in. A different
	// epoch means the lease changed hands, so the work in flight belongs
	// to a term that has ended and has to be discarded.
	leaderEpoch uint64
	// flushGate admits one flush at a time. A flush that overran its
	// deadline is abandoned, and a second one must not start alongside
	// it: a sink that buffers would otherwise write the same batch
	// twice.
	flushGate chan struct{}

	// checkpointMode is when checkpoints are taken: one of the
	// CheckpointMode constants, never empty. See the type documentation.
	checkpointMode string
	// checkpointBatch is Options.CheckpointBatch.
	checkpointBatch time.Duration

	// checkpointDirty is true when emitted progress has not been written to
	// the durable stores since the last successful flush. pendingToken and
	// pendingLedger are the position to save in a StateStore when it is
	// committed. Positions are held in memory and become durable only after
	// the buffered sink has flushed (or after an unbuffered sink's Emit).
	checkpointDirty    bool
	pendingToken       string
	pendingLedger      uint32
	lastCheckpoint     time.Time
	checkpointInterval time.Duration
	// immediateCheckpoint is true when the sink opts into emit-time
	// checkpoints because its Emit is already durable.
	immediateCheckpoint bool
	// archiveLimitReached records that the record limit was satisfied while
	// emitting archive records, so the run finishes after recovery.
	archiveLimitReached bool

	// txSink is the transactional sink, when the configured sink supports it
	// and has it enabled. It is resolved once at construction so the hot emit
	// path does not repeat interface checks.
	txSink TransactionalSink
	// txActive is the transaction currently open for a page, if any.
	txActive Tx
	// suppressPageReport delays OnPage callbacks until a transactional batch
	// has committed, so a rolled-back page is never reported as delivered.
	suppressPageReport bool
}

// DefaultCheckpointInterval is how often a stream flushes and checkpoints
// emitted progress when no page boundary has been reached.
const DefaultCheckpointInterval = 5 * time.Second

// Checkpoint modes for Options.CheckpointMode.
const (
	// CheckpointModeRecord commits the position after every delivered
	// record, flushing a buffered sink each time.
	CheckpointModeRecord = "record"
	// CheckpointModePage commits the position after every fully emitted
	// page and at least every CheckpointInterval. It is the default.
	CheckpointModePage = "page"
	// CheckpointModeLedger commits the position at every ledger boundary as
	// well, grouped by Options.CheckpointBatch.
	CheckpointModeLedger = "ledger"
)

// DefaultCheckpointBatch is the ledger-boundary grouping window the CLI uses
// for --checkpoint ledger. It is far below a ledger close (about five
// seconds), so a stream following the network commits every ledger on its
// own, while a backfill that crosses hundreds of ledgers a second commits a
// few times a second rather than once per ledger.
const DefaultCheckpointBatch = 250 * time.Millisecond

type pendingPage struct {
	page   Page
	lastID string
	// records identifies the unique records first seen on this page, so
	// client-side rejections can be removed from its delivered count.
	records map[string]struct{}
}

// Validate reports invalid option combinations before a stream starts.
//
// It is the single place library callers and the CLI can check options: the
// gap strategy is parsed here rather than silently defaulting to GapFail, and
// negative limits or bounds are rejected instead of being clamped without
// notice. Zero values remain valid and select the documented defaults.
func (o Options) Validate() error {
	if _, err := ParseGapStrategy(string(o.GapStrategy)); err != nil {
		return err
	}
	if o.Limit < 0 {
		return fmt.Errorf("limit must not be negative: %d", o.Limit)
	}
	if o.MaxRetries < 0 {
		return fmt.Errorf("max retries must not be negative: %d", o.MaxRetries)
	}
	if o.MaxGapRecoveries < 0 {
		return fmt.Errorf("max gap recoveries must not be negative: %d", o.MaxGapRecoveries)
	}
	if o.BackfillWorkers < 0 {
		return fmt.Errorf("backfill workers must not be negative: %d", o.BackfillWorkers)
	}
	if o.PollInterval < 0 {
		return fmt.Errorf("poll interval must not be negative: %s", o.PollInterval)
	}
	if o.DrainTimeout < 0 {
		return fmt.Errorf("drain timeout must not be negative: %s", o.DrainTimeout)
	}
	if o.AdaptiveMin < 0 {
		return fmt.Errorf("adaptive min poll must not be negative: %s", o.AdaptiveMin)
	}
	if o.AdaptiveMax < 0 {
		return fmt.Errorf("adaptive max poll must not be negative: %s", o.AdaptiveMax)
	}
	if o.AdaptiveMin > 0 && o.AdaptiveMax > 0 && o.AdaptiveMax < o.AdaptiveMin {
		return fmt.Errorf("adaptive max poll (%s) must not be less than adaptive min poll (%s)",
			o.AdaptiveMax, o.AdaptiveMin)
	}
	switch o.CheckpointMode {
	case "", CheckpointModeRecord, CheckpointModePage, CheckpointModeLedger:
	default:
		return fmt.Errorf("unknown checkpoint mode %q; expected \"record\", \"page\" or \"ledger\"", o.CheckpointMode)
	}
	if o.CheckpointBatch < 0 {
		return fmt.Errorf("checkpoint batch must not be negative: %s", o.CheckpointBatch)
	}
	if o.DedupPersist < 0 {
		return fmt.Errorf("dedup persist must not be negative: %d", o.DedupPersist)
	}
	return nil
}

// NewTailer validates opts and returns a Tailer wired to src and sink.
//
// An invalid option combination is reported as an error instead of silently
// falling back to a default, so a library caller cannot get fail-on-gap
// behaviour from a mistyped strategy without noticing.
func NewTailer(src Source, sink Sink, opts Options) (*Tailer, error) {
	if err := opts.Validate(); err != nil {
		return nil, fmt.Errorf("invalid stream options: %w", err)
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = DefaultPollInterval
	}
	if opts.Clock == nil {
		opts.Clock = RealClock{}
	}
	if opts.Backoff.Initial == 0 && opts.Backoff.Max == 0 {
		opts.Backoff = DefaultBackoff()
	}
	if opts.MaxRetryAfter > 0 && opts.Backoff.MaxRetryAfter == 0 {
		opts.Backoff.MaxRetryAfter = opts.MaxRetryAfter
	}
	strategy, _ := ParseGapStrategy(string(opts.GapStrategy))
	t := &Tailer{
		src:             src,
		sink:            sink,
		opts:            opts,
		cursor:          opts.StartCursor,
		deliveredCursor: opts.StartCursor,
		recovery: GapRecovery{
			Strategy:      strategy,
			MaxRecoveries: opts.MaxGapRecoveries,
			OnGap:         opts.OnGap,
		},
		reorder:   NewReorderBuffer(),
		flushGate: make(chan struct{}, 1),
	}
	if opts.CheckpointInterval <= 0 {
		t.checkpointInterval = DefaultCheckpointInterval
	} else {
		t.checkpointInterval = opts.CheckpointInterval
	}
	t.recovery.Archive = opts.GapArchive
	t.recovery.EmitArchive = t.emitArchiveRecords
	t.lastCheckpoint = opts.Clock.Now()
	t.txSink = transactionalSink(sink)
	if t.txSink != nil && opts.WAL != nil {
		return nil, fmt.Errorf("invalid stream options: transactional cursor cannot be combined with a write-ahead log")
	}
	if ic, ok := sink.(ImmediateCheckpointer); ok && ic.ImmediateCheckpoint() {
		t.immediateCheckpoint = true
	}
	t.checkpointMode = opts.CheckpointMode
	if t.checkpointMode == "" {
		t.checkpointMode = CheckpointModePage
	}
	t.checkpointBatch = opts.CheckpointBatch
	if opts.BackfillWorkers > 1 {
		t.reseq = NewResequenceBuffer(0, opts.ResequenceWindow)
	}
	if opts.Adaptive {
		t.adaptive = NewAdaptivePoller(opts.AdaptiveMin, opts.AdaptiveMax, 2)
		t.closeEst = NewLedgerCloseEstimator(DefaultCloseEMAWindow, opts.AdaptiveMin, opts.AdaptiveMax)
	}
	return t, nil
}

// wait returns how long to hold before the next poll, given what the last
// batch reported. The fixed interval is the default. With Adaptive set, the
// ledger close estimator schedules the poll for the predicted next close;
// for a source that reports no head ledger at all, the ledger-count poller
// in backoff.go tunes the wait instead.
func (t *Tailer) wait(b Batch) time.Duration {
	if t.adaptive == nil {
		return t.opts.PollInterval
	}
	newLedgers := t.newLedgers(b)
	if b.Latest == 0 {
		return t.adaptive.Observe(newLedgers)
	}
	observedAt := t.lastFetchAt
	if observedAt.IsZero() {
		observedAt = t.opts.Clock.Now()
	}
	t.closeEst.Observe(b.Latest, b.LatestCloseTime, observedAt)
	// Until the head has advanced at least once there is no interval to
	// predict from, and an RPC whose head is not moving at all is better
	// served by the ledger-count poller's widening idle backoff. Both are
	// fed every observation, so the switch is seamless.
	fallback := t.adaptive.Observe(newLedgers)
	if !t.closeEst.Ready() {
		return fallback
	}
	return t.closeEst.Sleep(t.opts.Clock.Now())
}

// newLedgers reports how many ledgers closed since the previous poll, or
// zero when the head did not advance or was reported out of order by a
// lagging backend, which is both indistinguishable from idle for tuning
// purposes and safe to treat as such.
func (t *Tailer) newLedgers(b Batch) int {
	if b.Latest == 0 || t.latestSeen == 0 || b.Latest <= t.latestSeen {
		t.latestSeen = b.Latest
		return 0
	}
	n := int64(b.Latest) - int64(t.latestSeen)
	t.latestSeen = b.Latest
	// The delta is only consumed against thresholds, so saturate at int32 to
	// stay portable without losing the decision.
	const int32Max = int64(1)<<31 - 1
	if n > int32Max {
		n = int32Max
	}
	return int(n)
}

// Stats returns a snapshot of what the run has done so far.
func (t *Tailer) Stats() Stats { return t.stats }

// Cursor returns the position the stream has reached, suitable for resuming
// a later run.
func (t *Tailer) Cursor() string { return t.deliveredCursor }

// Run drives the stream until it completes, hits an error, or ctx is
// cancelled.
//
// Cancellation is a clean stop, not a failure: Run flushes the sink and
// returns nil so that Ctrl-C on a tail does not look like a crash.
func (t *Tailer) Run(ctx context.Context) (err error) {
	defer func() {
		// The records still in the sink's buffer are flushed on the way
		// out, and only after a successful flush is the pending position
		// committed. A failure there is reported when the run otherwise
		// succeeded, and is left out when it did not: the cause of the
		// failure is the more useful of the two.
		flushCtx := context.WithoutCancel(ctx)
		flushErr := t.flushOutput(flushCtx)
		if flushErr == nil {
			if cpErr := t.commitCheckpoint(flushCtx); cpErr != nil && err == nil && !IsCancellation(cpErr) {
				err = cpErr
			}
		}
		if flushErr != nil && err == nil {
			err = fmt.Errorf("flushing output: %w", flushErr)
		}
	}()

	if err := t.restore(ctx); err != nil {
		if IsCancellation(err) {
			return t.finish(nil)
		}
		return err
	}
	if err := t.restoreState(); err != nil {
		return err
	}
	if err := t.replayWAL(ctx); err != nil {
		if IsCancellation(err) {
			return t.finish(nil)
		}
		return err
	}
	if t.opts.Limit > 0 && t.stats.Emitted >= t.opts.Limit {
		return t.finish(nil)
	}

	for {
		if err := ctx.Err(); err != nil {
			return t.finish(nil)
		}

		// A standby must not fetch. It would emit the same records as the
		// leader and fight it for the cursor, which is the duplication the
		// lease exists to prevent.
		leading, err := t.leadership(ctx)
		if err != nil {
			return err
		}
		if !leading {
			return t.finish(nil)
		}

		// A rewind is applied before the fetch, so a request made while the
		// stream is running takes effect at a page boundary rather than in
		// the middle of a page.
		if err := t.applyRewind(); err != nil {
			return t.finish(err)
		}

		pollCtx, batch, err := t.pollPage(ctx)
		if err != nil {
			if isCallerCancellation(ctx, err) {
				return t.finish(nil)
			}
			return err
		}

		gapErr := t.checkGap(batch)
		if gapErr == nil {
			gapErr = t.checkRewindGap(batch)
		}
		// The rewind check applies to the page that follows the rewind.
		// Once that page has been seen the target has been passed, and
		// comparing it with a later retention floor would report a gap
		// that is not one: the server's floor moves forward with time.
		t.rewoundTo = 0

		if gapErr != nil {
			t.stats.Gaps++
			recovered, recoverErr := t.recovery.HandleContext(ctx, t.src, gapErr)
			if recoverErr != nil {
				t.releaseBatchRecords(batch)
				return recoverErr
			}
			if recovered {
				t.releaseBatchRecords(batch)
				t.stats.Recovered = t.recovery.Recovered()
				t.stats.Backfilled = t.recovery.Backfilled()
				t.cursor = ""
				if t.archiveLimitReached {
					return t.finish(nil)
				}
				continue
			}
		}

		t.queuePage(batch)
		done, _, err := t.emit(pollCtx, batch)
		if err != nil {
			t.releaseBatchRecords(batch)
			if IsCancellation(err) {
				return t.finish(nil)
			}
			return err
		}
		t.reportProgress(batch)
		t.releaseBatchRecords(batch)
		// A bounded follow has all it needs once the available pages are
		// drained and the buffered suffix satisfies the limit. Do not wait
		// for another ledger just to finish an explicitly bounded request.
		if !done && !batch.Full && t.opts.Limit > 0 && t.stats.Emitted+t.pendingCount() >= t.opts.Limit {
			done, _, err = t.emitReady(pollCtx, t.flushPending())
			if err != nil {
				return err
			}
		}
		if done {
			return t.finish(nil)
		}

		t.reportReadyPages()

		// Advance only after a fully successful emit. If emitting failed we
		// return above with the cursor untouched, so a caller retrying the
		// whole run resumes from the same place rather than past the failure.
		cursorChanged := false
		if batch.NextCursor != "" && batch.NextCursor != t.cursor {
			// The page boundary is the first point at which the resume
			// position may move; it is committed only after the sink has
			// flushed the page, so a crash can never resume past records
			// still sitting in a buffer.
			t.cursor = batch.NextCursor
			cursorChanged = true
			// The fetch cursor is past every record of the page, including
			// any the reorder buffer still holds back for the next page.
			// Committing it then would make a restart resume beyond records
			// that were never delivered, so the resume point stays at the
			// last delivered record until the buffer has released them all.
			if ledger, ok := t.src.CursorLedger(t.cursor); ok && t.pendingCount() == 0 {
				t.pendingToken = t.cursor
				t.pendingLedger = ledger
			}
			t.checkpointDirty = true
		}
		if t.checkpointDirty && (len(batch.Records) > 0 || cursorChanged || batch.Full) {
			if err := t.flushAndCheckpoint(ctx); err != nil {
				if IsCancellation(err) {
					return t.finish(nil)
				}
				return err
			}
		}

		// A full page means the server already has more for us; keep draining
		// before sleeping, so backfill runs at network speed rather than at
		// one page per poll interval.
		if batch.Full {
			continue
		}

		if !t.opts.Follow {
			return t.finish(nil)
		}

		if err := t.waitWithCheckpoint(ctx, t.wait(batch)); err != nil {
			if IsCancellation(err) {
				return t.finish(nil)
			}
			return err
		}
	}
}

func (t *Tailer) releaseBatchRecords(batch Batch) {
	// Process receives the source's backing slice and may retain it. Otherwise
	// only the slice storage is recycled; the Records' payloads remain owned.
	if t.opts.Process != nil {
		return
	}
	if source, ok := t.src.(interface{ releaseRecords([]Record) }); ok {
		source.releaseRecords(batch.Records)
	}
}

// leadership waits until this instance holds the lease and reports whether
// the stream may continue.
//
// The first time leadership is taken the stream is rewound to the cursor
// the previous leader committed, so a standby that takes over picks up the
// work that was left behind instead of continuing from its own fetch
// cursor, which may be ahead of what was actually delivered.
//
// The same happens after a handover in the other direction: an instance that
// was fenced and later takes the lease back starts a new term, so it
// rewinds again rather than continuing from a cursor the new leader has
// already moved past.
func (t *Tailer) leadership(ctx context.Context) (bool, error) {
	if t.opts.Leader == nil {
		return true, nil
	}
	leader, err := t.opts.Leader.Ensure(ctx)
	if err != nil {
		return false, err
	}
	if !leader {
		return false, nil
	}
	epoch := t.opts.Leader.Epoch()
	if t.leading && epoch == t.leaderEpoch {
		return true, nil
	}
	t.leading = true
	t.leaderEpoch = epoch
	// The pages queued before the handover describe work the previous
	// leader did, so they are dropped rather than committed.
	t.pages = nil
	// The previous leader saved the fingerprints it delivered with its
	// last checkpoint; loading them stops this term from re-emitting the
	// records it replays from just before that checkpoint.
	if t.opts.State != nil && t.opts.DedupWindow != nil {
		st, err := t.opts.State.Load()
		if err != nil {
			return false, fmt.Errorf("loading the de-duplication window: %w", err)
		}
		if st.Source == t.src.Name() {
			t.restoreDedupWindow(st)
		}
	}
	if t.opts.LeaderResume == nil {
		return true, nil
	}
	cursor, err := t.opts.LeaderResume(ctx)
	if err != nil {
		return false, fmt.Errorf("resuming from the committed cursor: %w", err)
	}
	if cursor != "" {
		t.cursor = cursor
		t.deliveredCursor = cursor
		// Positions held in memory belonged to the previous term and were
		// never committed; the new term starts from the committed cursor.
		t.checkpointDirty = false
		t.pendingToken = ""
		t.pendingLedger = 0
	}
	return true, nil
}

// pendingMinLedger reports the lowest ledger sequence currently held in the
// reorder or resequence buffer (not yet delivered to the sink).
func (t *Tailer) pendingMinLedger() (uint32, bool) {
	if t.reseq != nil {
		if len(t.reseq.h) == 0 {
			return 0, false
		}
		return t.reseq.h[0].Sequence, true
	}
	if t.reorder == nil || len(t.reorder.pending) == 0 {
		return 0, false
	}
	minSeq := t.reorder.pending[0].Sequence
	for _, r := range t.reorder.pending[1:] {
		if r.Sequence < minSeq {
			minSeq = r.Sequence
		}
	}
	return minSeq, true
}

// reportProgress tells the caller how far the stream has got.
//
// Progress is measured from the ledger the stream has scanned through rather
// than only the last emitted record, so quiet or heavily filtered streams do
// not accumulate artificial lag while caught up. Records still held in the
// reorder or resequence buffer are not yet delivered and cap the reported
// position below their ledger.
func (t *Tailer) reportProgress(b Batch) {
	scanned := t.scannedLedger
	for _, r := range b.Records {
		if r.Sequence > scanned {
			scanned = r.Sequence
		}
	}
	if b.NextCursor != "" {
		if ledger, ok := t.src.CursorLedger(b.NextCursor); ok && ledger > scanned {
			scanned = ledger
		}
	}
	if !b.Full && b.Latest > scanned {
		scanned = b.Latest
	}
	t.scannedLedger = scanned

	current := scanned
	if minPending, ok := t.pendingMinLedger(); ok {
		if minPending == 0 {
			current = 0
		} else if current >= minPending {
			current = minPending - 1
		}
	}
	if current > t.currentLedger {
		t.currentLedger = current
	}
	if t.opts.OnProgress == nil {
		return
	}
	t.opts.OnProgress(Progress{
		CurrentLedger:     t.currentLedger,
		LastEmittedLedger: t.lastEmittedLedger,
		LatestLedger:      b.Latest,
	})
}

// Drain flushes everything the stream is holding and stops cleanly.
//
// It is what a graceful shutdown calls. The records still held in the
// reorder buffer are written to the sink, the sink is flushed, and the
// pages that were delivered are reported, so the final cursor is committed
// before the process goes away.
//
// The timeout bounds how long the drain may take. A drain that overruns it
// is reported as a failure rather than waited out: a process that is about
// to be killed cannot be helped by a longer flush.
//
// Drain must be called after the run has stopped. It is not safe to call
// while the tailer is still fetching.
func (t *Tailer) Drain(ctx context.Context, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	done := make(chan error, 1)
	go func() {
		done <- t.drain(ctx)
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("draining the stream: %w", ctx.Err())
	}
}

// drain performs the flush without a deadline of its own.
//
// It runs on its own goroutine so that Drain can honour its timeout: a sink
// that is stuck on a slow network cannot be interrupted, but the process
// waiting for it can give up.
//
// A configured limit is respected: the records the limit left buffered are
// dropped rather than emitted, because a request for N records must not
// quietly become N plus whatever the run happened to be holding.
func (t *Tailer) drain(ctx context.Context) error {
	if t.opts.Limit == 0 || t.stats.Emitted < t.opts.Limit {
		if _, _, err := t.emitReady(ctx, t.flushPending()); err != nil {
			return err
		}
	}
	t.reportReadyPages()
	if err := t.flushOutput(ctx); err != nil {
		return fmt.Errorf("flushing output: %w", err)
	}
	if err := t.commitCheckpoint(ctx); err != nil {
		return err
	}
	return nil
}

// finish emits whatever the stream is still holding and commits the final
// cursor.
//
// The sink is not flushed here: Run flushes it once, on the way out, so a
// run that ends flushes exactly once whatever path it ended by.
func (t *Tailer) finish(err error) error {
	if err == nil && (t.opts.Limit == 0 || t.stats.Emitted < t.opts.Limit) {
		if _, _, flushErr := t.emitReady(context.Background(), t.flushPending()); flushErr != nil {
			return flushErr
		}
	}
	t.reportReadyPages()
	return err
}

// flushOutput flushes the sink.
//
// Only one flush runs at a time. A flush that overran its deadline is
// abandoned, and a second one waits for it rather than starting alongside
// it: a sink that buffers would otherwise write the same batch twice.
//
// The whole operation, waiting included, is bounded by Options.DrainTimeout
// when one is configured.
func (t *Tailer) flushOutput(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if t.opts.DrainTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.opts.DrainTimeout)
		defer cancel()
	}

	select {
	case t.flushGate <- struct{}{}:
	case <-ctx.Done():
		return fmt.Errorf("waiting for the output to flush: %w", ctx.Err())
	}

	done := make(chan error, 1)
	go func() {
		// The gate is released by the goroutine that holds it, so an
		// abandoned flush keeps it and no second flush starts until it
		// is done.
		defer func() { <-t.flushGate }()
		if cf, ok := t.sink.(ContextFlusher); ok {
			done <- cf.FlushContext(ctx)
			return
		}
		done <- t.sink.Flush()
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// commitCheckpoint writes the pending position to the cursor store and the
// state store. It must only be called after the sink has durably accepted
// every pending record (or for an unbuffered sink, after Emit returned nil).
func (t *Tailer) commitCheckpoint(ctx context.Context) error {
	if !t.checkpointDirty {
		return nil
	}
	if err := t.persist(ctx); err != nil {
		return err
	}
	if err := t.persistState(t.pendingToken, t.pendingLedger); err != nil {
		return err
	}
	t.checkpointDirty = false
	t.lastCheckpoint = t.opts.Clock.Now()
	return nil
}

// flushAndCheckpoint flushes a buffered sink and then commits the pending
// position. Positions emitted since the last successful flush stay in memory,
// so a crash before the flush can never make the state file point past records
// that were only in a buffer.
func (t *Tailer) flushAndCheckpoint(ctx context.Context) error {
	if !t.checkpointDirty {
		return nil
	}
	if !t.immediateCheckpoint {
		if err := t.flushOutput(ctx); err != nil {
			return err
		}
	}
	return t.commitCheckpoint(ctx)
}

// waitWithCheckpoint sleeps for d, flushing and checkpointing if pending
// progress would otherwise wait longer than the checkpoint interval.
func (t *Tailer) waitWithCheckpoint(ctx context.Context, d time.Duration) error {
	interval := t.checkpointInterval
	if !t.checkpointDirty || interval <= 0 || d <= interval {
		return t.opts.Clock.Sleep(ctx, d)
	}
	deadline := t.opts.Clock.Now().Add(d)
	if err := t.opts.Clock.Sleep(ctx, interval); err != nil {
		return err
	}
	if err := t.flushAndCheckpoint(ctx); err != nil {
		return err
	}
	remaining := deadline.Sub(t.opts.Clock.Now())
	if remaining <= 0 {
		return nil
	}
	return t.opts.Clock.Sleep(ctx, remaining)
}

// pollPage fetches one page inside a poll_page span and returns the span's
// context as well as the page, so the filter_event and sink_write spans for
// that page nest beneath it. That hierarchy is what makes a trace show
// "fetch, parse, filter, write" as one unit of work.
func (t *Tailer) pollPage(ctx context.Context) (context.Context, Batch, error) {
	pollCtx, span := Tracer().Start(ctx, "poll_page")
	if span.IsRecording() {
		span.SetAttributes(
			attribute.String("stream.source", t.src.Name()),
			attribute.Int64("ledger.sequence", int64(t.lastLedger)),
		)
		if t.cursor != "" {
			span.SetAttributes(attribute.String("stream.cursor", t.cursor))
		}
	}

	batch, err := t.fetchWithRetry(pollCtx)
	if err != nil {
		RecordSpanError(span, err)
		span.End()
		return pollCtx, Batch{}, err
	}
	if span.IsRecording() {
		span.SetAttributes(
			attribute.Int64("ledger.latest", int64(batch.Latest)),
			attribute.Int("stream.page_records", len(batch.Records)),
		)
	}
	span.End()
	return pollCtx, batch, nil
}

// fetchWithRetry calls the Source, retrying transient failures with backoff
// and always reusing the same cursor so that no record can be skipped.
func (t *Tailer) fetchWithRetry(ctx context.Context) (Batch, error) {
	var attempt int
	for {
		started := t.opts.Clock.Now()
		batch, err := t.src.Fetch(ctx, t.cursor)
		elapsed := t.opts.Clock.Now().Sub(started)
		if t.opts.OnFetchLatency != nil {
			t.opts.OnFetchLatency(elapsed)
		}
		if err == nil {
			t.stats.Fetches++
			if t.closeEst != nil {
				t.lastFetchAt = t.opts.Clock.Now()
				t.closeEst.ObserveLatency(elapsed)
			}
			return batch, nil
		}

		if isCallerCancellation(ctx, err) {
			return Batch{}, err
		}
		if !rpc.IsRetryable(err) {
			return Batch{}, fmt.Errorf("%s stream: %w", t.src.Name(), err)
		}

		attempt++
		t.stats.Retries++
		if t.opts.MaxRetries > 0 && attempt > t.opts.MaxRetries {
			return Batch{}, fmt.Errorf(
				"%s stream: giving up after %d consecutive failures: %w",
				t.src.Name(), attempt-1, err)
		}

		delay, rateLimited := t.opts.Backoff.RetryDelay(attempt, err)
		if rateLimited && t.opts.OnRateLimitWait != nil {
			t.opts.OnRateLimitWait(delay)
		}
		if t.opts.OnRetry != nil {
			t.opts.OnRetry(attempt, delay, err)
		}
		if sleepErr := t.opts.Clock.Sleep(ctx, delay); sleepErr != nil {
			return Batch{}, sleepErr
		}
	}
}

// retentionChecker is optionally implemented by sources backed by a multi-endpoint
// pool so checkGap only reports a retention gap when no healthy endpoint in the
// pool retains the cursor's ledger.
type retentionChecker interface {
	RetainsLedger(ledger uint32) bool
}

// checkGap reports whether the stream has fallen behind the server's
// retention window, which is the only circumstance under which records are
// irrecoverably lost.
//
// It only applies once a cursor exists: the first fetch has not resumed from
// anywhere, and an out-of-range start ledger is rejected by the server with a
// clearer message than this check could produce.
func (t *Tailer) checkGap(b Batch) *GapError {
	if t.cursor == "" || b.Oldest == 0 {
		return nil
	}
	at, ok := t.src.CursorLedger(t.cursor)
	if !ok {
		return nil
	}
	if at < b.Oldest {
		if rc, ok := t.src.(retentionChecker); ok && rc.RetainsLedger(at) {
			return nil
		}
		return &GapError{Source: t.src.Name(), From: at, Oldest: b.Oldest}
	}
	return nil
}

// applyRewind consumes a pending rewind request and repositions the stream.
//
// Repositioning clears the cursor and the de-duplication mark, which is what
// makes the records in between be emitted again: a rewind is deliberate
// reprocessing, and it is the only way a stream re-emits a record within a
// single run.
func (t *Tailer) applyRewind() error {
	if t.opts.Rewind == nil {
		return nil
	}
	req, ok := t.opts.Rewind.Take()
	if !ok {
		return nil
	}

	if t.reseq != nil {
		if _, _, err := t.emitReady(context.Background(), t.reseq.Flush()); err != nil {
			return err
		}
		t.reseq = NewResequenceBuffer(0, t.opts.ResequenceWindow)
	}
	if t.reorder != nil {
		if _, _, err := t.emitReady(context.Background(), t.reorder.Flush()); err != nil {
			return err
		}
		t.reorder = NewReorderBuffer()
	}

	anchor, ok := t.rewindAnchor(req)
	if !ok {
		return fmt.Errorf(
			"cannot rewind the %s stream: it has not reached a position yet", t.src.Name())
	}
	target, err := req.Distance.Target(anchor)
	if err != nil {
		return fmt.Errorf("rewinding the %s stream: %w", t.src.Name(), err)
	}

	rewinder, ok := t.src.(Rewinder)
	if !ok {
		return fmt.Errorf(
			"source %q cannot be rewound because it does not implement Rewinder", t.src.Name())
	}

	rewinder.Rewind(target.Ledger)
	t.cursor = ""
	t.lastID = ""
	t.rewoundTo = target.Ledger
	t.stats.Rewinds++

	if t.opts.OnRewind != nil {
		t.opts.OnRewind(target)
	}
	return nil
}

// rewindAnchor reports the position a rewind is measured from.
//
// An explicit anchor wins, because the caller knows where it wants the step
// measured from. Otherwise the step is measured from the stream's own
// position: the cursor it reached, or the last record it emitted.
func (t *Tailer) rewindAnchor(req RewindRequest) (uint32, bool) {
	if req.Anchor != 0 {
		return req.Anchor, true
	}
	if t.cursor != "" {
		if at, ok := t.src.CursorLedger(t.cursor); ok {
			return at, true
		}
	}
	if t.lastLedger != 0 {
		return t.lastLedger, true
	}
	return 0, false
}

// checkRewindGap reports whether a rewind reached past the server's
// retention window.
//
// Rewinding is a request to reprocess records, so landing before the oldest
// retained ledger means the records that were wanted are gone. That is a
// gap, and it is reported like any other rather than skipped over.
func (t *Tailer) checkRewindGap(b Batch) *GapError {
	if t.rewoundTo == 0 || b.Oldest == 0 {
		return nil
	}
	if t.rewoundTo < b.Oldest {
		return &GapError{Source: t.src.Name(), From: t.rewoundTo, Oldest: b.Oldest}
	}
	return nil
}

// restore loads a persisted position, if any, before the first fetch.
//
// A transactional sink that stores the cursor alongside its records is
// consulted first, so a restart resumes from the cursor committed in the same
// transaction as the last records. A missing row is a first run and leaves the
// configured start position alone. Any other failure is fatal: carrying on
// would mean claiming durability the operator asked for and silently not
// having it.
func (t *Tailer) restore(ctx context.Context) error {
	if t.txSink != nil {
		if loader := transactionalLoader(t.sink, t.txSink); loader != nil {
			state, err := loader.LoadCursor(ctx, t.storeKey())
			switch {
			case errors.Is(err, ErrNoCursor):
				// Fall through to Options.Store only when a separate cursor
				// store was also configured, preserving compatibility with
				// deployments migrating to a transactional backend.
				if t.opts.Store == nil {
					return nil
				}
			case err != nil:
				return fmt.Errorf("restoring transactional cursor: %w", err)
			default:
				t.cursor = state.Cursor
				t.lastID = state.LastID
				t.deliveredCursor = state.Cursor
				t.persisted, t.persistedOK = state, true
				return nil
			}
		}
	}
	if t.opts.Store == nil {
		return nil
	}
	state, err := t.opts.Store.Load(ctx, t.storeKey())
	switch {
	case errors.Is(err, ErrNoCursor):
		return nil
	case err != nil:
		return fmt.Errorf("restoring cursor: %w", err)
	}
	t.cursor = state.Cursor
	t.lastID = state.LastID
	// Restoring counts as persisted: it is the same position, already durable.
	t.persisted, t.persistedOK = state, true
	return nil
}

// persist writes the position reached so far to the cursor store.
//
// It is called by commitCheckpoint, after the sink has flushed, at the
// points Options.CheckpointMode selects. The resume point only ever moves to
// a page boundary once the whole page is out, and LastID suppresses the
// replay of what was already emitted from inside the page, so a checkpoint
// taken mid-page (at a ledger boundary, on the interval, or per record)
// still resumes after the last flushed record. A position that has not moved
// is not written again.
//
// When the sink is a TransactionalSink, persist is a no-op because the sink's
// transaction already atomically committed the record and cursor via
// CommitWithCursor. The tailer still calls persist for compatibility, but it
// returns immediately.
func (t *Tailer) persist(ctx context.Context) error {
	if t.opts.Store == nil {
		return nil
	}

	// When a transactional sink is active, the cursor is already committed
	// atomically with the records via CommitWithCursor, so there is nothing
	// additional to do here.
	if t.txSink != nil {
		return nil
	}

	state := CursorState{Cursor: t.cursor, LastID: t.lastID}
	if t.persistedOK && state == t.persisted {
		return nil
	}
	if err := t.opts.Store.Save(ctx, t.storeKey(), state); err != nil {
		return fmt.Errorf("persisting cursor: %w", err)
	}
	t.persisted, t.persistedOK = state, true
	return nil
}

// storeKey is the row the position lives under: an explicit key when the
// caller named one, the Source's name otherwise.
func (t *Tailer) storeKey() string {
	if t.opts.StoreKey != "" {
		return t.opts.StoreKey
	}
	return t.src.Name()
}

// reportsPage reports whether a page moved the stream forward.
//
// An empty page that leaves the cursor where it was says nothing new, and
// reporting it would fill a cursor journal with duplicates of the position
// already recorded.
func (t *Tailer) reportsPage(b Batch) bool {
	return len(b.Records) > 0 || (b.NextCursor != "" && b.NextCursor != t.cursor)
}

// queuePage remembers a fetched position without publishing it before the
// reorder buffer has delivered that page, including earlier pending pages.
func (t *Tailer) queuePage(b Batch) {
	if !t.reportsPage(b) {
		return
	}
	p := pendingPage{
		page:    Page{Source: t.src.Name(), Cursor: b.NextCursor},
		lastID:  t.lastID,
		records: make(map[string]struct{}),
	}
	if len(t.pages) > 0 {
		p.lastID = t.pages[len(t.pages)-1].lastID
	}
	seen := make(map[string]bool)
	for _, r := range b.Records {
		if r.ID > p.lastID {
			p.lastID = r.ID
		}
		_, buffered := t.reorder.seen[r.ID]
		if r.ID > t.lastID && !buffered && !seen[r.ID] {
			p.page.Records++
			p.records[r.ID] = struct{}{}
		}
		seen[r.ID] = true
	}
	if ledger, ok := t.src.CursorLedger(b.NextCursor); ok {
		p.page.Ledger = ledger
	}
	t.pages = append(t.pages, p)
}

func (t *Tailer) reportReadyPages() {
	if t.suppressPageReport {
		return
	}
	for len(t.pages) > 0 && t.pages[0].lastID <= t.lastID {
		p := t.pages[0].page
		t.pages[0] = pendingPage{}
		t.pages = t.pages[1:]
		if p.Cursor != "" {
			t.deliveredCursor = p.Cursor
		}
		if t.opts.OnPage != nil {
			t.opts.OnPage(p)
		}
	}
}

func (t *Tailer) pendingCount() int {
	if t.reseq != nil {
		return t.reseq.Len()
	}
	return len(t.reorder.pending)
}

func (t *Tailer) flushPending() []Record {
	if t.reseq != nil {
		return t.reseq.Flush()
	}
	return t.reorder.Flush()
}

// emitArchiveRecords delivers a complete, ordered archive backfill. The
// reorder buffer is flushed afterwards because the archive records may end
// inside a ledger whose successor has not been fetched yet.
func (t *Tailer) emitArchiveRecords(records []Record) error {
	if len(records) == 0 {
		return nil
	}
	sortRecords(records)
	done, _, err := t.emit(context.Background(), Batch{Records: records})
	if err != nil {
		return err
	}
	if done {
		t.archiveLimitReached = true
		return nil
	}
	done, _, err = t.emitReady(context.Background(), t.flushPending())
	if err != nil {
		return err
	}
	if done {
		t.archiveLimitReached = true
	}
	return nil
}

// emit writes a batch's records, suppressing any the server replayed, and
// reports whether the configured limit has been reached and records written.
func (t *Tailer) emit(ctx context.Context, b Batch) (done bool, emitted int, err error) {
	if t.txSink != nil {
		return t.emitTransactional(ctx, b)
	}
	if t.reseq != nil {
		ready, err := t.reseq.Push(b.Records)
		if err != nil {
			return false, 0, err
		}
		return t.emitReady(ctx, ready)
	}
	if t.opts.Store != nil {
		return t.emitReady(ctx, b.Records)
	}
	return t.emitReady(ctx, t.reorder.Add(b.Records))
}

// emitTransactional delivers one page in a single sink transaction and commits
// the records and page cursor atomically. A failure rolls back the transaction
// and leaves the tailer's cursor untouched, so a restart fetches the same page
// again with neither duplicates nor gaps.
func (t *Tailer) emitTransactional(ctx context.Context, b Batch) (done bool, emitted int, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(b.Records) == 0 && b.NextCursor == "" {
		return false, 0, nil
	}
	if t.opts.Leader != nil && !t.stillLeader() {
		return false, 0, ErrLeaseLost
	}

	var tx Tx
	if t.opts.Leader != nil {
		if fenced, ok := t.txSink.(FencedTransactionalSink); ok {
			tx, err = fenced.BeginBatchWithFence(ctx, FenceToken{Holder: t.opts.Leader.Holder(), Epoch: t.leaderEpoch})
		} else {
			tx, err = t.txSink.BeginBatch(ctx)
		}
	} else {
		tx, err = t.txSink.BeginBatch(ctx)
	}
	if err != nil {
		return false, 0, fmt.Errorf("beginning transactional batch: %w", err)
	}
	t.txActive = tx
	fail := func(cause error) (bool, int, error) {
		rbErr := rollbackTx(tx, ctx)
		t.txActive = nil
		if rbErr != nil {
			return false, emitted, errors.Join(cause, fmt.Errorf("rolling back transactional batch: %w", rbErr))
		}
		return false, emitted, cause
	}

	t.suppressPageReport = true
	defer func() { t.suppressPageReport = false }()

	for _, r := range b.Records {
		if t.opts.UntilLedger > 0 && r.Sequence > t.opts.UntilLedger {
			done = true
			break
		}
		if !t.opts.UntilTime.IsZero() && !r.Time.IsZero() && r.Time.After(t.opts.UntilTime) {
			done = true
			break
		}
		if t.lastID != "" && r.ID <= t.lastID {
			t.stats.Duplicates++
			continue
		}
		matched, filterErr := t.matchFilter(ctx, r)
		if filterErr != nil {
			return fail(filterErr)
		}
		if !matched {
			continue
		}
		if emitErr := tx.Emit(r); emitErr != nil {
			return fail(fmt.Errorf("writing record %s: %w", r.ID, emitErr))
		}
		emitted++
		t.lastID = r.ID
		t.lastLedger = r.Sequence
		if r.Sequence > t.lastEmittedLedger {
			t.lastEmittedLedger = r.Sequence
		}
		t.pendingToken = r.ID
		t.pendingLedger = r.Sequence
		t.stats.Emitted++
		if t.opts.Limit > 0 && t.stats.Emitted >= t.opts.Limit {
			done = true
			break
		}
	}
	if !done {
		if t.opts.UntilLedger > 0 && t.lastLedger >= t.opts.UntilLedger {
			done = true
		}
		if !t.opts.UntilTime.IsZero() && !t.lastTime.IsZero() && !t.lastTime.Before(t.opts.UntilTime) {
			done = true
		}
	}

	// A stale leader must never advance the cursor. This check runs after
	// all records were written and immediately before commit; a sink that
	// shares its database with the lease also verifies the fence inside its
	// commit transaction.
	if t.opts.Leader != nil && !t.stillLeader() {
		return fail(ErrLeaseLost)
	}

	state := CursorState{
		Key:    t.storeKey(),
		Cursor: b.NextCursor,
		LastID: t.lastID,
	}
	if done || state.Cursor == "" {
		// Stopping mid-page or without a source cursor must not advance the
		// resume position past the last record actually persisted.
		if t.lastID != "" {
			state.Cursor = t.lastID
		} else {
			state.Cursor = t.cursor
		}
	}
	if commitErr := tx.CommitWithCursor(ctx, state); commitErr != nil {
		return fail(fmt.Errorf("committing transactional batch: %w", commitErr))
	}
	t.txActive = nil
	t.cursor = state.Cursor
	t.deliveredCursor = state.Cursor
	t.persisted, t.persistedOK = state, true
	t.checkpointDirty = true
	t.lastCheckpoint = t.opts.Clock.Now()
	t.suppressPageReport = false
	t.reportReadyPages()
	return done, emitted, nil
}

// stillLeader reports whether this instance still owns the lease term it
// started the current page under.
func (t *Tailer) stillLeader() bool {
	if t.opts.Leader == nil {
		return true
	}
	return t.opts.Leader.IsLeader() && t.opts.Leader.Epoch() == t.leaderEpoch
}

func (t *Tailer) emitReady(ctx context.Context, records []Record) (done bool, emitted int, err error) {
	if len(records) == 0 {
		return false, 0, nil
	}
	if t.opts.Process != nil {
		records, err = t.opts.Process(records)
		if err != nil {
			return false, 0, err
		}
	}
	if t.opts.WAL != nil {
		return t.emitReadyWithWAL(ctx, records)
	}
	for _, r := range records {
		if t.pastEnd(r) {
			t.stats.EndReached = true
			return true, emitted, nil
		}
		// IDs are fixed-width and zero-padded, so this comparison is a
		// chronological one. Anything at or before the high-water mark is a
		// replay after a reconnect, or an out-of-order server response.
		if t.lastID != "" && r.ID <= t.lastID {
			t.stats.Duplicates++
			continue
		}
		matched, err := t.matchFilter(ctx, r)
		if err != nil {
			return false, emitted, err
		}
		if !matched {
			continue
		}
		if err := t.deliverRecord(ctx, r); err != nil {
			return false, emitted, err
		}
		emitted++
		if t.opts.Limit > 0 && t.stats.Emitted >= t.opts.Limit {
			return true, emitted, nil
		}
	}
	if t.reachedEnd() {
		t.stats.EndReached = true
		return true, emitted, nil
	}
	return false, emitted, nil
}

// pastEnd reports whether r lies beyond the run's end bound (UntilLedger or
// UntilTime). Both bounds are inclusive, so a record at exactly the bound is
// not past it.
func (t *Tailer) pastEnd(r Record) bool {
	if t.opts.UntilLedger > 0 && r.Sequence > t.opts.UntilLedger {
		return true
	}
	return !t.opts.UntilTime.IsZero() && !r.Time.IsZero() && r.Time.After(t.opts.UntilTime)
}

// reachedEnd reports whether the stream has processed everything up to its
// end bound, even when no record fell on the bound itself.
func (t *Tailer) reachedEnd() bool {
	if t.opts.UntilLedger > 0 && t.lastLedger >= t.opts.UntilLedger {
		return true
	}
	return !t.opts.UntilTime.IsZero() && !t.lastTime.IsZero() && !t.lastTime.Before(t.opts.UntilTime)
}

func (t *Tailer) emitReadyWithWAL(ctx context.Context, records []Record) (done bool, emitted int, err error) {
	toDeliver := make([]Record, 0, len(records))
	remaining := -1
	if t.opts.Limit > 0 {
		remaining = t.opts.Limit - t.stats.Emitted
		if remaining <= 0 {
			return true, 0, nil
		}
	}
	// The end bound applies here exactly as in emitReady: records past it
	// are never journaled or delivered, and reaching it ends the run.
	pastEnd := false
	for _, r := range records {
		if t.pastEnd(r) {
			pastEnd = true
			break
		}
		if t.lastID != "" && r.ID <= t.lastID {
			t.stats.Duplicates++
			continue
		}
		matched, err := t.matchFilter(ctx, r)
		if err != nil {
			return false, 0, err
		}
		if !matched {
			continue
		}
		toDeliver = append(toDeliver, r)
		if remaining > 0 && len(toDeliver) >= remaining {
			break
		}
	}
	if len(toDeliver) == 0 {
		if pastEnd || t.reachedEnd() {
			t.stats.EndReached = true
			return true, 0, nil
		}
		return false, 0, nil
	}
	if err := t.opts.WAL.AppendBatch(toDeliver); err != nil {
		return false, 0, fmt.Errorf("journaling page to wal: %w", err)
	}
	for _, r := range toDeliver {
		if err := t.deliverRecord(ctx, r); err != nil {
			return false, emitted, err
		}
		emitted++
	}
	if err := t.flushOutput(ctx); err != nil {
		return false, emitted, fmt.Errorf("flushing output: %w", err)
	}
	if err := t.opts.WAL.Commit(); err != nil {
		return false, emitted, fmt.Errorf("committing wal: %w", err)
	}
	if pastEnd || t.reachedEnd() {
		t.stats.EndReached = true
		return true, emitted, nil
	}
	return t.opts.Limit > 0 && t.stats.Emitted >= t.opts.Limit, emitted, nil
}

func (t *Tailer) replayWAL(ctx context.Context) error {
	if t.opts.WAL == nil {
		return nil
	}
	replayed, err := t.opts.WAL.Replay()
	if err != nil {
		return fmt.Errorf("replaying wal: %w", err)
	}
	if len(replayed) == 0 {
		return nil
	}
	for _, r := range replayed {
		if t.lastID != "" && r.ID <= t.lastID {
			t.stats.Duplicates++
			continue
		}
		if err := t.deliverRecord(ctx, r); err != nil {
			return err
		}
		if t.opts.Limit > 0 && t.stats.Emitted >= t.opts.Limit {
			break
		}
	}
	if err := t.flushOutput(ctx); err != nil {
		return fmt.Errorf("flushing replayed wal records: %w", err)
	}
	if err := t.opts.WAL.Commit(); err != nil {
		return fmt.Errorf("committing replayed wal: %w", err)
	}
	return nil
}

func (t *Tailer) matchFilter(ctx context.Context, r Record) (bool, error) {
	if t.opts.Filter == nil {
		return true, nil
	}
	_, filterSpan := Tracer().Start(ctx, "filter_event")
	if filterSpan.IsRecording() {
		filterSpan.SetAttributes(RecordAttributes(r)...)
	}
	matched, err := t.opts.Filter.Match(r)
	if filterSpan.IsRecording() {
		filterSpan.SetAttributes(attribute.Bool("filter.matched", matched))
	}
	if err != nil {
		RecordSpanError(filterSpan, err)
	}
	filterSpan.End()
	if err != nil {
		return false, fmt.Errorf("filtering record %s: %w", r.ID, err)
	}
	if !matched {
		t.lastID = r.ID
		t.lastLedger = r.Sequence
		t.stats.LastLedger = r.Sequence
		t.pendingToken = r.ID
		t.pendingLedger = r.Sequence
		t.checkpointDirty = true
		t.stats.Filtered++
		for i := range t.pages {
			if _, ok := t.pages[i].records[r.ID]; ok {
				t.pages[i].page.Records--
				delete(t.pages[i].records, r.ID)
				break
			}
		}
		t.reportReadyPages()
		return false, nil
	}
	return true, nil
}

func (t *Tailer) deliverRecord(ctx context.Context, r Record) error {
	if err := t.checkpointLedgerBoundary(ctx, r); err != nil {
		return err
	}
	// The sink_write span covers the external write. A sink that accepts
	// the context can nest its own per-destination spans beneath it; one
	// that does not is still measured, just as a single span.
	sinkCtx, sinkSpan := Tracer().Start(ctx, "sink_write")
	if sinkSpan.IsRecording() {
		sinkSpan.SetAttributes(RecordAttributes(r)...)
		sinkSpan.SetAttributes(attribute.String("sink.type", fmt.Sprintf("%T", t.sink)))
	}
	var emitErr error
	if contextSink, ok := t.sink.(ContextSink); ok {
		emitErr = contextSink.EmitContext(sinkCtx, r)
	} else {
		emitErr = t.sink.Emit(r)
	}
	if emitErr != nil {
		RecordSpanError(sinkSpan, emitErr)
		sinkSpan.End()
		return fmt.Errorf("writing record %s: %w", r.ID, emitErr)
	}
	sinkSpan.End()
	t.lastID = r.ID
	t.lastLedger = r.Sequence
	t.stats.LastLedger = r.Sequence
	if r.Sequence > t.lastEmittedLedger {
		t.lastEmittedLedger = r.Sequence
	}
	t.pendingToken = r.ID
	t.pendingLedger = r.Sequence
	t.checkpointDirty = true
	t.stats.Emitted++
	t.reportReadyPages()

	// The position is held in memory and only committed after the sink
	// has flushed (or immediately for an unbuffered sink whose Emit is
	// already durable). Record mode flushes and commits every record; in
	// the other modes a checkpoint on the configured interval bounds how
	// long progress can wait when no page or ledger boundary arrives.
	switch {
	case t.immediateCheckpoint:
		return t.commitCheckpoint(ctx)
	case t.checkpointMode == CheckpointModeRecord:
		return t.flushAndCheckpoint(ctx)
	case t.checkpointInterval > 0 && t.opts.Clock.Now().Sub(t.lastCheckpoint) >= t.checkpointInterval:
		return t.flushAndCheckpoint(ctx)
	}
	return nil
}

// checkpointLedgerBoundary takes the ledger-boundary checkpoint of
// CheckpointModeLedger before r is delivered.
//
// Records arrive in ID order, and IDs order by ledger first, so when r
// belongs to a later ledger than the pending position, every record of that
// position's ledger has been delivered (or filtered): the pending position
// is the end of a complete ledger. Flushing and committing it here, before
// r reaches the sink, is what bounds a crash's replay to the ledger in
// progress instead of the rest of the page.
//
// A boundary reached less than CheckpointBatch after the last checkpoint is
// left pending, so the next boundary past the window, the page boundary or
// the interval commits it together with the ledgers after it: one flush and
// one state write for the group.
func (t *Tailer) checkpointLedgerBoundary(ctx context.Context, r Record) error {
	if t.checkpointMode != CheckpointModeLedger || !t.checkpointDirty || t.immediateCheckpoint {
		return nil
	}
	if t.pendingLedger == 0 || r.Sequence <= t.pendingLedger {
		return nil
	}
	if t.checkpointBatch > 0 && t.opts.Clock.Now().Sub(t.lastCheckpoint) < t.checkpointBatch {
		return nil
	}
	return t.flushAndCheckpoint(ctx)
}

// restoreState resumes the in-memory position from the persisted one.
//
// The saved position wins over a freshly configured start, because that is
// what "durable" means. A state file written by a different stream is
// refused rather than misapplied, and a token the Source cannot interpret is
// reported before any request is made rather than surfacing as a confusing
// server rejection mid-run.
func (t *Tailer) restoreState() error {
	if t.opts.State == nil {
		return nil
	}
	st, err := t.opts.State.Load()
	if err != nil {
		return fmt.Errorf("loading stream state: %w", err)
	}
	if st.Source == "" {
		// Nothing persisted yet: start where the Source was configured.
		return nil
	}
	if st.Source != t.src.Name() {
		return fmt.Errorf(
			"state holds a position for the %q stream, but this run follows %q; use a separate state file per stream",
			st.Source, t.src.Name())
	}
	if st.PagingToken != "" {
		if _, ok := t.src.CursorLedger(st.PagingToken); !ok {
			return fmt.Errorf(
				"state file cursor %q is not a valid %s cursor", st.PagingToken, t.src.Name())
		}
		t.cursor = st.PagingToken
	}
	t.lastID = st.LastID
	t.restoreDedupWindow(st)
	t.lastCheckpoint = t.opts.Clock.Now()
	return nil
}

// restoreDedupWindow reloads the de-duplication fingerprints saved with st
// into the configured window. Keys already in memory are kept: they name
// records this process delivered, which are no less delivered for being
// absent from the checkpoint.
func (t *Tailer) restoreDedupWindow(st State) {
	if t.opts.DedupWindow == nil || len(st.DedupWindow) == 0 {
		return
	}
	t.opts.DedupWindow.Restore(st.DedupWindow)
}

// persistState saves the current position, recording pagingToken as the resume
// point and the tailer's high-water mark. It is a no-op when no StateStore
// is configured, which keeps the non-durable path free of extra work.
func (t *Tailer) persistState(pagingToken string, ledger uint32) error {
	if t.opts.State == nil {
		return nil
	}
	if pagingToken == "" {
		pagingToken = t.lastID
	}
	if pagingToken == "" && t.lastID == "" {
		return nil
	}
	st := State{
		Version:        StateVersion,
		Source:         t.src.Name(),
		Ledger:         ledger,
		PagingToken:    pagingToken,
		Cursor:         pagingToken,
		LastID:         t.lastID,
		UpdatedAt:      t.opts.Clock.Now(),
		CheckpointMode: t.checkpointMode,
	}
	if t.opts.DedupPersist > 0 {
		st.DedupWindow = t.opts.DedupWindow.Snapshot(t.opts.DedupPersist)
	}
	if err := t.opts.State.Save(st); err != nil {
		return fmt.Errorf("persisting stream position: %w", err)
	}
	return nil
}

// Ledger close estimation for the adaptive poller.
//
// Stellar ledgers close roughly every five seconds, but the interval is not
// fixed: validator voting delays and load spikes stretch it to eight seconds
// or more for runs of ledgers at a time. A poller that only reacts to "did a
// new ledger appear?" either polls far more often than ledgers close, wasting
// RPC calls on empty answers, or lags well behind the head. The estimator
// below instead predicts when the next ledger will close and schedules the
// poll for the moment its answer should first include it.
const (
	// DefaultCloseEMAWindow is how many recent ledger intervals the
	// exponential moving average effectively spans.
	DefaultCloseEMAWindow = 10
	// DefaultCloseEstimateMinSleep and DefaultCloseEstimateMaxSleep clamp
	// the scheduled wait. The floor keeps a late ledger from turning into a
	// tight retry loop; the ceiling keeps a stalled network from parking
	// the stream for longer than an operator would notice.
	DefaultCloseEstimateMinSleep = 500 * time.Millisecond
	DefaultCloseEstimateMaxSleep = 10 * time.Second
)

// LedgerCloseEstimator predicts the next ledger close from an exponential
// moving average of observed close intervals, and turns that prediction into
// a poll wait:
//
//	sleep = (lastClose + emaInterval + margin) - now - estimatedRpcLatency
//
// clamped into [MinSleep, MaxSleep].
//
// lastClose is the server-reported close time of the newest ledger when the
// source provides it (getEvents, getLedgers and getTransactions all do) and
// the time the advance was observed otherwise. estimatedRpcLatency is an EMA
// of how long fetches take, subtracted so the response — not the request —
// lands at the target. margin is a small, self-tuning allowance for the gap
// between a ledger closing and the RPC serving it, plus the one-second
// granularity of reported close times: it grows on each poll that arrives
// before the ledger it expected, and shrinks slowly on polls that find
// exactly one new ledger, so the schedule locks on just behind the head.
//
// When the expected ledger is overdue the wait backs off from MinSleep,
// doubling on each consecutive empty poll up to the estimated interval, so a
// stretched close costs a handful of polls rather than one every MinSleep.
//
// The estimator is not safe for concurrent use; it lives inside the tailer's
// goroutine, like AdaptivePoller.
type LedgerCloseEstimator struct {
	// MinSleep and MaxSleep bound every wait returned.
	MinSleep time.Duration
	MaxSleep time.Duration

	alpha float64

	interval   float64 // EMA of seconds-per-ledger, in nanoseconds
	intervals  int     // samples folded into interval
	latency    float64 // EMA of fetch round-trip, in nanoseconds
	latencies  int
	margin     time.Duration
	lastLedger uint32
	lastClose  time.Time
	misses     int
}

// NewLedgerCloseEstimator returns an estimator whose EMA spans roughly window
// intervals (smoothing factor 2/(window+1)) and whose waits are clamped to
// [minSleep, maxSleep]. Non-positive arguments fall back to the defaults.
func NewLedgerCloseEstimator(window int, minSleep, maxSleep time.Duration) *LedgerCloseEstimator {
	if window <= 0 {
		window = DefaultCloseEMAWindow
	}
	if minSleep <= 0 {
		minSleep = DefaultCloseEstimateMinSleep
	}
	if maxSleep <= 0 {
		maxSleep = DefaultCloseEstimateMaxSleep
	}
	if maxSleep < minSleep {
		maxSleep = minSleep
	}
	return &LedgerCloseEstimator{
		MinSleep: minSleep,
		MaxSleep: maxSleep,
		alpha:    2 / float64(window+1),
	}
}

// Ready reports whether at least one ledger close interval has been
// observed, so Sleep is scheduling from data rather than the nominal cadence.
func (e *LedgerCloseEstimator) Ready() bool { return e.intervals > 0 }

// Interval returns the current estimate of the time between ledger closes,
// or RoughLedgerCloseInterval before any interval has been observed.
func (e *LedgerCloseEstimator) Interval() time.Duration {
	if e.intervals == 0 {
		return RoughLedgerCloseInterval
	}
	return time.Duration(e.interval)
}

// Latency returns the current estimate of a fetch's round-trip time.
func (e *LedgerCloseEstimator) Latency() time.Duration { return time.Duration(e.latency) }

// NextClose returns when the next ledger is expected to close, or the zero
// time before a ledger has been observed.
func (e *LedgerCloseEstimator) NextClose() time.Time {
	if e.lastClose.IsZero() {
		return time.Time{}
	}
	return e.lastClose.Add(e.Interval())
}

// ObserveLatency folds one fetch round-trip into the latency estimate.
func (e *LedgerCloseEstimator) ObserveLatency(d time.Duration) {
	if d < 0 {
		return
	}
	e.latency = e.ema(e.latency, float64(d), e.latencies)
	e.latencies++
}

// Observe records the head a poll reported. latest is the newest ledger,
// closedAt its server-reported close time (zero if unknown), and observedAt
// when the poll's answer arrived.
func (e *LedgerCloseEstimator) Observe(latest uint32, closedAt, observedAt time.Time) {
	if latest == 0 {
		return
	}
	if closedAt.IsZero() {
		// Without a server timestamp the best estimate of when the head
		// moved is when the server answered, about half a round trip
		// before the answer arrived.
		closedAt = observedAt.Add(-time.Duration(e.latency / 2))
	}
	if e.lastLedger == 0 {
		e.lastLedger, e.lastClose = latest, closedAt
		return
	}
	if latest <= e.lastLedger {
		// No new ledger. Only a poll scheduled for an expected close counts
		// as early; one taken before the estimate exists does not.
		e.misses++
		if e.intervals > 0 {
			e.adjustMargin(+marginStep)
		}
		return
	}
	delta := latest - e.lastLedger
	if dt := closedAt.Sub(e.lastClose); dt > 0 {
		e.interval = e.ema(e.interval, float64(dt)/float64(delta), e.intervals)
		e.intervals++
	}
	switch {
	case delta == 1 && e.misses == 0:
		// Found exactly the ledger expected, first try: creep the target
		// earlier so the schedule hugs the close.
		e.adjustMargin(-marginStep / 4)
	case delta > 1:
		// Missed whole ledgers: the target is too late.
		e.adjustMargin(-marginStep)
	}
	e.lastLedger, e.lastClose = latest, closedAt
	e.misses = 0
}

// marginStep is how far one early poll moves the availability margin.
const marginStep = 250 * time.Millisecond

// adjustMargin moves the margin by d within ±half an interval. It may go
// negative: when close times are inferred from observation rather than
// reported by the server, the anchor itself runs late, and only a negative
// margin can pull the schedule back toward the real close.
func (e *LedgerCloseEstimator) adjustMargin(d time.Duration) {
	limit := e.Interval() / 2
	e.margin += d
	if e.margin < -limit {
		e.margin = -limit
	}
	if e.margin > limit {
		e.margin = limit
	}
}

// Sleep returns how long to wait, from now, before the next poll.
func (e *LedgerCloseEstimator) Sleep(now time.Time) time.Duration {
	if e.lastClose.IsZero() {
		return e.clamp(e.Interval())
	}
	target := e.NextClose().Add(e.margin)
	d := target.Sub(now) - e.Latency()
	if d <= 0 {
		// The expected ledger is due or overdue. Retry soon, but back off
		// on each consecutive empty poll so a stretched close is not
		// hammered.
		d = e.MinSleep
		for i := 1; i < e.misses && d < e.Interval(); i++ {
			d *= 2
		}
		if d > e.Interval() {
			d = e.Interval()
		}
	}
	return e.clamp(d)
}

func (e *LedgerCloseEstimator) clamp(d time.Duration) time.Duration {
	if d < e.MinSleep {
		return e.MinSleep
	}
	if d > e.MaxSleep {
		return e.MaxSleep
	}
	return d
}

// ema folds sample into prev; the first sample seeds the average outright so
// the estimate is not dragged toward zero while it warms up.
func (e *LedgerCloseEstimator) ema(prev, sample float64, n int) float64 {
	if n == 0 {
		return sample
	}
	return e.alpha*sample + (1-e.alpha)*prev
}

// unixCloseTime converts an RPC close timestamp in Unix seconds to a time,
// mapping the zero "not reported" value to the zero time.
func unixCloseTime(sec int64) time.Time {
	if sec <= 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}
