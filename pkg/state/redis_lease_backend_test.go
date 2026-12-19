package state_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Unix(1700000000, 0).UTC()}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Sleep(ctx context.Context, _ time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Millisecond):
		return nil
	}
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type memRedisEntry struct {
	val       string
	expiresAt time.Time
}

type memRedisClient struct {
	mu    sync.Mutex
	clock *testClock
	data  map[string]memRedisEntry
}

func newMemRedisClient(clock *testClock) *memRedisClient {
	return &memRedisClient{
		clock: clock,
		data:  map[string]memRedisEntry{},
	}
}

func (m *memRedisClient) liveLocked(key string) (memRedisEntry, bool) {
	e, ok := m.data[key]
	if !ok {
		return memRedisEntry{}, false
	}
	if !e.expiresAt.IsZero() && !e.expiresAt.After(m.clock.Now()) {
		delete(m.data, key)
		return memRedisEntry{}, false
	}
	return e, true
}

func (m *memRedisClient) Get(_ context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.liveLocked(key)
	if !ok {
		return "", state.ErrRedisNil
	}
	return e.val, nil
}

func (m *memRedisClient) Set(_ context.Context, key string, value any, expiration time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var exp time.Time
	if expiration > 0 {
		exp = m.clock.Now().Add(expiration)
	}
	m.data[key] = memRedisEntry{val: toString(value), expiresAt: exp}
	return nil
}

func (m *memRedisClient) SetNX(_ context.Context, key string, value any, expiration time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.liveLocked(key); ok {
		return false, nil
	}
	var exp time.Time
	if expiration > 0 {
		exp = m.clock.Now().Add(expiration)
	}
	m.data[key] = memRedisEntry{val: toString(value), expiresAt: exp}
	return true, nil
}

func (m *memRedisClient) Eval(_ context.Context, _ string, _ []string, _ ...any) (any, error) {
	return nil, nil
}

func (m *memRedisClient) Del(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

func (m *memRedisClient) Close() error { return nil }

func toString(v any) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return ""
	}
}

func TestRedisLeaseBackendLeaderElection(t *testing.T) {
	t.Parallel()

	clock := newTestClock()
	client := newMemRedisClient(clock)

	b1, err := state.NewRedisLeaseBackend(client, "prism:ha:test", clock)
	if err != nil {
		t.Fatalf("NewRedisLeaseBackend(1) error = %v", err)
	}
	lease, err := state.NewRedisLease(client, "prism:ha:test")
	if err != nil {
		t.Fatalf("NewRedisLease() error = %v", err)
	}
	b2 := lease.Backend(clock)

	e1, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
		Backend:   b1,
		Holder:    "pod-1",
		Heartbeat: 5 * time.Second,
		TTL:       15 * time.Second,
		Clock:     clock,
	})
	if err != nil {
		t.Fatalf("NewLeaderElection(1) error = %v", err)
	}
	defer func() { _ = e1.Close() }()

	e2, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
		Backend:   b2,
		Holder:    "pod-2",
		Heartbeat: 5 * time.Second,
		TTL:       15 * time.Second,
		Clock:     clock,
	})
	if err != nil {
		t.Fatalf("NewLeaderElection(2) error = %v", err)
	}
	defer func() { _ = e2.Close() }()

	// Mutual exclusion.
	if ok, err := e1.Acquire(context.Background()); err != nil || !ok {
		t.Fatalf("e1.Acquire() = %v, %v; want true, nil", ok, err)
	}
	epoch1 := e1.Epoch()
	if epoch1 != 1 {
		t.Fatalf("epoch1 = %d, want 1", epoch1)
	}
	if ok, err := e2.Acquire(context.Background()); err != nil || ok {
		t.Fatalf("e2.Acquire() while held = %v, %v; want false, nil", ok, err)
	}

	// Renew extends expiry.
	before, ok := e1.Record()
	if !ok {
		t.Fatal("Record() returned false")
	}
	clock.advance(2 * time.Second)
	if renewed, err := e1.Renew(context.Background()); err != nil || !renewed {
		t.Fatalf("e1.Renew() = %v, %v; want true, nil", renewed, err)
	}
	after, _ := e1.Record()
	if !after.ExpiresAt.After(before.ExpiresAt) {
		t.Errorf("ExpiresAt did not advance: before=%v after=%v", before.ExpiresAt, after.ExpiresAt)
	}

	// Expiry takeover fences old leader and advances epoch monotonically.
	clock.advance(20 * time.Second)
	if ok, err := e2.Acquire(context.Background()); err != nil || !ok {
		t.Fatalf("e2.Acquire() after expiry = %v, %v; want true, nil", ok, err)
	}
	epoch2 := e2.Epoch()
	if epoch2 <= epoch1 {
		t.Fatalf("epoch2 = %d, want > %d", epoch2, epoch1)
	}
	if renewed, err := e1.Renew(context.Background()); err != nil || renewed {
		t.Fatalf("e1.Renew() after takeover = %v, %v; want false, nil", renewed, err)
	}
	if e1.IsLeader() {
		t.Error("old leader still thinks it leads after being fenced")
	}

	// Release hands off with another monotonic epoch increment.
	if err := e2.Release(context.Background()); err != nil {
		t.Fatalf("e2.Release() error = %v", err)
	}
	if ok, err := e1.Acquire(context.Background()); err != nil || !ok {
		t.Fatalf("e1.Acquire() after release = %v, %v; want true, nil", ok, err)
	}
	if e1.Epoch() <= epoch2 {
		t.Errorf("epoch3 = %d, want > %d", e1.Epoch(), epoch2)
	}
}
