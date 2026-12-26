package stream_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

func txTestRecords(n int, start int) []stream.Record {
	out := make([]stream.Record, 0, n)
	for i := 0; i < n; i++ {
		id := start + i + 1
		out = append(out, streamtest.Event().
			ID(fmt.Sprintf("%010d", id)).
			Ledger(uint32(id)).
			Build())
	}
	return out
}

// resumingSource serves records strictly after the supplied cursor, like a
// real source, so a restarted tailer proves the persisted cursor is used.
type resumingSource struct {
	records  []stream.Record
	pageSize int
}

func (*resumingSource) Name() string { return "resuming" }

func (s *resumingSource) Fetch(_ context.Context, cursor string) (stream.Batch, error) {
	start := 0
	for i, r := range s.records {
		if r.ID <= cursor {
			start = i + 1
			continue
		}
		break
	}
	if start >= len(s.records) {
		return stream.Batch{}, nil
	}
	end := start + s.pageSize
	if end > len(s.records) {
		end = len(s.records)
	}
	page := append([]stream.Record(nil), s.records[start:end]...)
	return stream.Batch{
		Records:    page,
		NextCursor: page[len(page)-1].ID,
		Full:       len(page) == s.pageSize,
	}, nil
}

func (*resumingSource) CursorLedger(string) (uint32, bool) { return 0, false }

type txStore struct {
	mu         sync.Mutex
	rows       map[string]stream.Record
	order      []string
	cursors    map[string]stream.CursorState
	commits    int
	rollbacks  int
	begins     int
	direct     []stream.Record
	failCommit error
	failEmit   error
	onEmit     func()
	checkFence bool
	holder     string
	epoch      uint64
}

func newTxStore() *txStore {
	return &txStore{
		rows:    make(map[string]stream.Record),
		cursors: make(map[string]stream.CursorState),
	}
}

func (s *txStore) ids() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.order))
	for _, id := range s.order {
		if _, ok := s.rows[id]; ok {
			out = append(out, id)
		}
	}
	return out
}

func (s *txStore) cursor(key string) (stream.CursorState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.cursors[key]
	return st, ok
}

type fakeTxSink struct {
	store          *txStore
	transactional  bool
	emitted        int
	commitFenceHit bool
}

var (
	_ stream.Sink                      = (*fakeTxSink)(nil)
	_ stream.TransactionalSink         = (*fakeTxSink)(nil)
	_ stream.TransactionalCursorLoader = (*fakeTxSink)(nil)
	_ stream.TransactionalCursorToggle = (*fakeTxSink)(nil)
	_ stream.FencedTransactionalSink   = (*fakeTxSink)(nil)
)

func (s *fakeTxSink) Emit(r stream.Record) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	s.emitted++
	s.store.direct = append(s.store.direct, r)
	return nil
}

func (*fakeTxSink) Flush() error { return nil }

func (s *fakeTxSink) TransactionalCursorEnabled() bool { return s.transactional }

func (s *fakeTxSink) LoadCursor(_ context.Context, key string) (stream.CursorState, error) {
	st, ok := s.store.cursor(key)
	if !ok {
		return stream.CursorState{}, fmt.Errorf("cursor %q: %w", key, stream.ErrNoCursor)
	}
	return st, nil
}

func (s *fakeTxSink) BeginBatch(ctx context.Context) (stream.Tx, error) {
	return s.begin(ctx, nil)
}

func (s *fakeTxSink) BeginBatchWithFence(ctx context.Context, fence stream.FenceToken) (stream.Tx, error) {
	return s.begin(ctx, &fence)
}

func (s *fakeTxSink) begin(_ context.Context, fence *stream.FenceToken) (stream.Tx, error) {
	s.store.mu.Lock()
	s.store.begins++
	s.store.mu.Unlock()
	return &fakeStreamTx{sink: s, fence: fence}, nil
}

type fakeStreamTx struct {
	sink   *fakeTxSink
	fence  *stream.FenceToken
	staged []stream.Record
	closed bool
}

func (tx *fakeStreamTx) Emit(r stream.Record) error {
	tx.sink.store.mu.Lock()
	failEmit := tx.sink.store.failEmit
	onEmit := tx.sink.store.onEmit
	tx.sink.store.onEmit = nil
	tx.sink.store.mu.Unlock()
	if failEmit != nil {
		return failEmit
	}
	if onEmit != nil {
		onEmit()
	}
	tx.staged = append(tx.staged, r)
	return nil
}

func (tx *fakeStreamTx) CommitWithCursor(_ context.Context, cursor stream.CursorState) error {
	s := tx.sink.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx.closed {
		return errors.New("transaction already finished")
	}
	tx.closed = true
	if s.checkFence {
		if tx.fence == nil || s.holder != tx.fence.Holder || s.epoch != tx.fence.Epoch {
			s.rollbacks++
			return fmt.Errorf("commit fence rejected: %w", stream.ErrLeaseLost)
		}
		tx.sink.commitFenceHit = true
	}
	if s.failCommit != nil {
		s.rollbacks++
		return s.failCommit
	}
	for _, r := range tx.staged {
		if _, exists := s.rows[r.ID]; !exists {
			s.rows[r.ID] = r
			s.order = append(s.order, r.ID)
		}
	}
	s.cursors[cursor.Key] = cursor
	s.commits++
	return nil
}

func (tx *fakeStreamTx) Rollback(context.Context) error {
	s := tx.sink.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx.closed {
		return nil
	}
	tx.closed = true
	s.rollbacks++
	return nil
}

func TestTailerTransactionalCommitAndRestartRecovery(t *testing.T) {
	t.Parallel()
	store := newTxStore()
	first := &fakeTxSink{store: store, transactional: true}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(5, 0), pageSize: 2},
		first,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("first Run() error = %v", err)
	}
	ids := store.ids()
	if len(ids) != 5 {
		t.Fatalf("committed ids = %v, want 5 records", ids)
	}
	st, ok := store.cursor("events/test")
	if !ok || st.Cursor != "0000000005" || st.LastID != "0000000005" {
		t.Fatalf("committed cursor = %+v (found=%v), want 0000000005", st, ok)
	}
	if first.emitted != 0 {
		t.Errorf("non-transactional Emit called %d times, want 0", first.emitted)
	}

	// Restart against the same store with more records available. The
	// tailer must resume from the transactional cursor, not re-emit 1..5.
	second := &fakeTxSink{store: store, transactional: true}
	tailer2, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(7, 0), pageSize: 2},
		second,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer2.Run(context.Background()); err != nil {
		t.Fatalf("second Run() error = %v", err)
	}
	ids = store.ids()
	if len(ids) != 7 {
		t.Fatalf("committed ids after restart = %v, want 7 records", ids)
	}
	seen := make(map[string]bool, len(ids))
	for i, id := range ids {
		if seen[id] {
			t.Fatalf("duplicate id %q in %v", id, ids)
		}
		seen[id] = true
		want := fmt.Sprintf("%010d", i+1)
		if id != want {
			t.Fatalf("gap/order error at %d: got %q, want %q (%v)", i, id, want, ids)
		}
	}
	st, _ = store.cursor("events/test")
	if st.Cursor != "0000000007" {
		t.Errorf("cursor after restart = %q, want 0000000007", st.Cursor)
	}
}

func TestTailerTransactionalRollbackOnCommitAndEmitFailure(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fail func(*txStore)
	}{
		{
			name: "database failure during commit",
			fail: func(s *txStore) { s.failCommit = errors.New("commit failed") },
		},
		{
			name: "emit failure before commit",
			fail: func(s *txStore) { s.failEmit = errors.New("write failed") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newTxStore()
			sink := &fakeTxSink{store: store, transactional: true}
			tailer, err := stream.NewTailer(
				&resumingSource{records: txTestRecords(2, 0), pageSize: 2},
				sink,
				stream.Options{Clock: newFakeClock(), StoreKey: "events/test"},
			)
			if err != nil {
				t.Fatal(err)
			}
			tc.fail(store)
			if err := tailer.Run(context.Background()); err == nil {
				t.Fatal("Run() error = nil, want transaction failure")
			}
			if ids := store.ids(); len(ids) != 0 {
				t.Errorf("rows committed on failure = %v, want none", ids)
			}
			if _, ok := store.cursor("events/test"); ok {
				t.Error("cursor advanced after failed transaction")
			}
			if store.rollbacks == 0 {
				t.Error("transaction was not rolled back")
			}

			// Clear the failure and restart: no rows or cursor leaked, so
			// every record is delivered exactly once.
			store.mu.Lock()
			store.failCommit, store.failEmit = nil, nil
			store.mu.Unlock()
			sink2 := &fakeTxSink{store: store, transactional: true}
			tailer2, err := stream.NewTailer(
				&resumingSource{records: txTestRecords(2, 0), pageSize: 2},
				sink2,
				stream.Options{Clock: newFakeClock(), StoreKey: "events/test"},
			)
			if err != nil {
				t.Fatal(err)
			}
			if err := tailer2.Run(context.Background()); err != nil {
				t.Fatalf("Run() after clearing failure error = %v", err)
			}
			if ids := store.ids(); len(ids) != 2 {
				t.Errorf("rows after recovery = %v, want 2", ids)
			}
		})
	}
}

func TestTailerTransactionalResumesCommittedPageAfterCrash(t *testing.T) {
	t.Parallel()
	store := newTxStore()
	// Simulate a crash after the first page committed: the process ends
	// normally here, but no drain/flush is needed because the transaction
	// already made both rows and cursor durable.
	first := &fakeTxSink{store: store, transactional: true}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(2, 0), pageSize: 2},
		first,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test", Limit: 2},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, ok := store.cursor("events/test")
	if !ok || st.Cursor != "0000000002" {
		t.Fatalf("cursor after committed page = %+v (found=%v), want 0000000002", st, ok)
	}

	// Restart with the full stream: it must fetch only records after the
	// committed cursor, giving all four records with no duplicate and no gap.
	second := &fakeTxSink{store: store, transactional: true}
	tailer2, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(4, 0), pageSize: 2},
		second,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer2.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	ids := store.ids()
	if len(ids) != 4 {
		t.Fatalf("ids after restart = %v, want 4", ids)
	}
	for i, id := range ids {
		if want := fmt.Sprintf("%010d", i+1); id != want {
			t.Errorf("id[%d] = %q, want %q", i, id, want)
		}
	}
}

func TestTailerTransactionalDoesNotAdvancePastPartialPage(t *testing.T) {
	t.Parallel()
	store := newTxStore()
	sink := &fakeTxSink{store: store, transactional: true}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(4, 0), pageSize: 4},
		sink,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test", Limit: 1},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ids := store.ids(); len(ids) != 1 || ids[0] != "0000000001" {
		t.Fatalf("partial page ids = %v, want [0000000001]", ids)
	}
	st, ok := store.cursor("events/test")
	if !ok || st.Cursor != "0000000001" || st.LastID != "0000000001" {
		t.Fatalf("partial page cursor = %+v (found=%v), want cursor 0000000001", st, ok)
	}
}

func TestTailerTransactionalHAStaleLeaderCannotCommit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "leader.lock")
	leader := newElection(t, path, stream.RealClock{})
	defer func() { _ = leader.Close() }()
	if acquired, err := leader.Acquire(context.Background()); err != nil || !acquired {
		t.Fatalf("Acquire() = %v, %v, want lease", acquired, err)
	}

	store := newTxStore()
	store.checkFence = true
	store.holder = leader.Holder()
	store.epoch = leader.Epoch()
	// Mid-page, another instance steals the lease in the database while this
	// process still believes it leads. The in-transaction fence must reject
	// the commit and roll it back.
	store.onEmit = func() {
		store.mu.Lock()
		store.holder = "other-instance"
		store.epoch++
		store.mu.Unlock()
	}
	sink := &fakeTxSink{store: store, transactional: true}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(2, 0), pageSize: 2},
		sink,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test", Leader: leader},
	)
	if err != nil {
		t.Fatal(err)
	}
	err = tailer.Run(context.Background())
	if !errors.Is(err, stream.ErrLeaseLost) {
		t.Fatalf("Run() error = %v, want ErrLeaseLost", err)
	}
	if ids := store.ids(); len(ids) != 0 {
		t.Errorf("stale leader committed rows = %v, want none", ids)
	}
	if _, ok := store.cursor("events/test"); ok {
		t.Error("stale leader advanced the cursor")
	}
	if store.rollbacks == 0 {
		t.Error("stale leader transaction was not rolled back")
	}
	if sink.commitFenceHit {
		t.Error("fence unexpectedly passed for stale leader")
	}
}

func TestTailerTransactionalHAStopsWhenLeaseLostBeforeCommit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "leader.lock")
	leader := newElection(t, path, stream.RealClock{})
	if acquired, err := leader.Acquire(context.Background()); err != nil || !acquired {
		t.Fatalf("Acquire() = %v, %v, want lease", acquired, err)
	}
	store := newTxStore()
	store.onEmit = func() { _ = leader.Close() }
	sink := &fakeTxSink{store: store, transactional: true}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(2, 0), pageSize: 2},
		sink,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test", Leader: leader},
	)
	if err != nil {
		t.Fatal(err)
	}
	err = tailer.Run(context.Background())
	if !errors.Is(err, stream.ErrLeaseLost) {
		t.Fatalf("Run() error = %v, want ErrLeaseLost", err)
	}
	if ids := store.ids(); len(ids) != 0 {
		t.Errorf("rows committed after lease loss = %v, want none", ids)
	}
	if _, ok := store.cursor("events/test"); ok {
		t.Error("cursor advanced after lease loss")
	}
}

// memoryCursorStore is a minimal CursorStore for the non-transactional test.
type memoryCursorStore struct {
	mu     sync.Mutex
	states map[string]stream.CursorState
}

func (m *memoryCursorStore) Load(_ context.Context, key string) (stream.CursorState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[key]
	if !ok {
		return stream.CursorState{}, stream.ErrNoCursor
	}
	return st, nil
}

func (m *memoryCursorStore) Save(_ context.Context, key string, state stream.CursorState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.states == nil {
		m.states = make(map[string]stream.CursorState)
	}
	m.states[key] = state
	return nil
}

func TestTailerNonTransactionalModeStillUsesStore(t *testing.T) {
	t.Parallel()
	store := newTxStore()
	sink := &fakeTxSink{store: store, transactional: false}
	cursors := &memoryCursorStore{}
	tailer, err := stream.NewTailer(
		&resumingSource{records: txTestRecords(3, 0), pageSize: 3},
		sink,
		stream.Options{Clock: newFakeClock(), StoreKey: "events/test", Store: cursors},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sink.emitted != 3 {
		t.Errorf("direct Emit count = %d, want 3", sink.emitted)
	}
	if store.begins != 0 || store.commits != 0 {
		t.Errorf("transactional BeginBatch/commit used in non-transactional mode: begins=%d commits=%d", store.begins, store.commits)
	}
	st, err := cursors.Load(context.Background(), "events/test")
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if st.Cursor != "0000000003" {
		t.Errorf("persisted cursor = %q, want 0000000003", st.Cursor)
	}
}

// Verify the fake source respects cursor paging, so the transactional tests
// would fail if the tailer ignored the restored cursor.
func TestResumingSourceHonorsCursor(t *testing.T) {
	t.Parallel()
	src := &resumingSource{records: txTestRecords(4, 0), pageSize: 2}
	b, err := src.Fetch(context.Background(), "")
	if err != nil || len(b.Records) != 2 || b.NextCursor != "0000000002" || !b.Full {
		t.Fatalf("first Fetch = %+v, %v", b, err)
	}
	b, err = src.Fetch(context.Background(), "0000000002")
	if err != nil || len(b.Records) != 2 || b.Records[0].ID != "0000000003" {
		t.Fatalf("second Fetch = %+v, %v", b, err)
	}
}
