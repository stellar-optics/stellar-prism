package sink_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

type fakeLeaseRow struct {
	holder  string
	epoch   uint64
	expires time.Time
}

// fakeTimescaleTxDB is a transactional TimescaleDatabase test double. A
// transaction stages rows and a cursor, and only Commit applies them, which
// lets tests inject crashes and commit failures while checking atomicity.
type fakeTimescaleTxDB struct {
	mu        sync.Mutex
	execs     []string
	rows      map[string]map[string]bool
	rowOrder  []string
	cursors   map[string]stream.CursorState
	lease     fakeLeaseRow
	failCopy  bool
	failUps   bool
	failApply bool
	commits   int
	rollbacks int
}

func newFakeTimescaleTxDB() *fakeTimescaleTxDB {
	return &fakeTimescaleTxDB{
		rows:    make(map[string]map[string]bool),
		cursors: make(map[string]stream.CursorState),
	}
}

func (db *fakeTimescaleTxDB) Exec(_ context.Context, sql string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.execs = append(db.execs, sql)
	return nil
}

func (db *fakeTimescaleTxDB) CopyRows(_ context.Context, table string, _ []string, rows [][]any) (int64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.failCopy {
		return 0, errors.New("injected copy failure")
	}
	if db.rows[table] == nil {
		db.rows[table] = make(map[string]bool)
	}
	for _, row := range rows {
		id, _ := row[0].(string)
		if !db.rows[table][id] {
			db.rows[table][id] = true
			db.rowOrder = append(db.rowOrder, id)
		}
	}
	return int64(len(rows)), nil
}

func (db *fakeTimescaleTxDB) BeginTx(context.Context) (sink.TimescaleTx, error) {
	return &fakeTimescaleTx{db: db}, nil
}

func (db *fakeTimescaleTxDB) LoadCursor(_ context.Context, table, key string) (stream.CursorState, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if table != stream.DefaultPGCursorTable {
		return stream.CursorState{}, fmt.Errorf("unexpected cursor table %q", table)
	}
	st, ok := db.cursors[key]
	if !ok {
		return stream.CursorState{}, fmt.Errorf("cursor %q: %w", key, stream.ErrNoCursor)
	}
	return st, nil
}

func (db *fakeTimescaleTxDB) rowIDs(table string) []string {
	db.mu.Lock()
	defer db.mu.Unlock()
	ids := make([]string, 0, len(db.rows[table]))
	for id := range db.rows[table] {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (db *fakeTimescaleTxDB) cursor(key string) (stream.CursorState, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	st, ok := db.cursors[key]
	return st, ok
}

type fakeTimescaleTx struct {
	db     *fakeTimescaleTxDB
	staged [][]any
	rows   int
	done   bool
}

func (tx *fakeTimescaleTx) CopyRows(_ context.Context, table string, columns []string, rows [][]any) (int64, error) {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.db.failCopy {
		return 0, errors.New("injected copy failure")
	}
	tx.staged = append(tx.staged, rows...)
	tx.rows += len(rows)
	return int64(len(rows)), nil
}

func (tx *fakeTimescaleTx) UpsertCursor(_ context.Context, _ string, key string, st stream.CursorState) error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.db.failUps {
		return errors.New("injected cursor failure")
	}
	if tx.db.cursors == nil {
		tx.db.cursors = make(map[string]stream.CursorState)
	}
	// Store under a staging key that Commit promotes; rollback drops it so
	// the cursor is never visible before commit.
	tx.db.cursors["__staged__"+key] = st
	return nil
}

func (tx *fakeTimescaleTx) CheckLease(_ context.Context, _ string, _ string, holder string, epoch uint64, now time.Time) (bool, error) {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	l := tx.db.lease
	return l.holder == holder && l.epoch == epoch && l.expires.After(now), nil
}

func (tx *fakeTimescaleTx) Commit(_ context.Context) error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.done {
		return errors.New("transaction already finished")
	}
	tx.done = true
	if tx.db.failApply {
		// Nothing is applied, simulating a crash or database failure at commit;
		// PostgreSQL aborts the transaction, so count it as rolled back.
		tx.db.rollbacks++
		return errors.New("injected commit failure")
	}
	table := ""
	if tx.db.failCopy {
		return errors.New("injected copy failure at commit")
	}
	_ = table
	// Determine destination table from rows: the first CopyRows call already
	// checked failCopy; rows are inlined here under the default table for the
	// tests unless a custom table was used, so apply by searching all tables is
	// unnecessary. Tests always use the default "events" table.
	table = "events"
	if len(tx.staged) > 0 {
		if tx.db.rows[table] == nil {
			tx.db.rows[table] = make(map[string]bool)
		}
		for _, row := range tx.staged {
			id, _ := row[0].(string)
			if !tx.db.rows[table][id] {
				tx.db.rows[table][id] = true
				tx.db.rowOrder = append(tx.db.rowOrder, id)
			}
		}
	}
	for k, st := range tx.db.cursors {
		if len(k) > len("__staged__") && k[:len("__staged__")] == "__staged__" {
			delete(tx.db.cursors, k)
			tx.db.cursors[k[len("__staged__"):]] = st
		}
	}
	tx.db.commits++
	return nil
}

func (tx *fakeTimescaleTx) Rollback(_ context.Context) error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	if tx.done {
		return nil
	}
	tx.done = true
	for k := range tx.db.cursors {
		if len(k) > len("__staged__") && k[:len("__staged__")] == "__staged__" {
			delete(tx.db.cursors, k)
		}
	}
	tx.db.rollbacks++
	return nil
}

func TestTimescaleTransactionalCommitsRecordsAndCursorAtomically(t *testing.T) {
	t.Parallel()
	db := newFakeTimescaleTxDB()
	s, err := sink.NewTimescaleWithDatabase(context.Background(), db, sink.TimescaleConfig{
		Table:               "events",
		NoHypertable:        true,
		TransactionalCursor: true,
		CursorKey:           "events/test",
	})
	if err != nil {
		t.Fatalf("NewTimescaleWithDatabase() error = %v", err)
	}
	defer func() { _ = s.Close() }()
	if !s.TransactionalCursorEnabled() {
		t.Fatal("TransactionalCursorEnabled() = false, want true")
	}

	tx, err := s.BeginBatch(context.Background())
	if err != nil {
		t.Fatalf("BeginBatch() error = %v", err)
	}
	for _, r := range []stream.Record{
		streamtest.Event().ID("0001").Ledger(1).Build(),
		streamtest.Event().ID("0002").Ledger(1).Build(),
	} {
		if err := tx.Emit(r); err != nil {
			t.Fatalf("tx.Emit(%s) error = %v", r.ID, err)
		}
	}
	// Staged rows must not be visible before commit.
	if got := db.rowIDs("events"); len(got) != 0 {
		t.Fatalf("rows visible before commit = %v, want none", got)
	}
	wantCursor := stream.CursorState{Key: "events/test", Cursor: "cur-2", LastID: "0002"}
	if err := tx.CommitWithCursor(context.Background(), wantCursor); err != nil {
		t.Fatalf("CommitWithCursor() error = %v", err)
	}
	if got := db.rowIDs("events"); len(got) != 2 || got[0] != "0001" || got[1] != "0002" {
		t.Fatalf("committed rows = %v, want [0001 0002]", got)
	}
	gotCursor, err := s.LoadCursor(context.Background(), "events/test")
	if err != nil {
		t.Fatalf("LoadCursor() error = %v", err)
	}
	if gotCursor.Cursor != "cur-2" || gotCursor.LastID != "0002" {
		t.Errorf("loaded cursor = %+v, want cur-2 / 0002", gotCursor)
	}
	if s.Written() != 2 || s.Flushes() != 1 {
		t.Errorf("Written/Flushes = %d/%d, want 2/1", s.Written(), s.Flushes())
	}

	// Replaying the same page (e.g. after a crash before cursor observation)
	// upserts by ID and does not duplicate rows.
	tx2, err := s.BeginBatch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []stream.Record{
		streamtest.Event().ID("0001").Ledger(1).Build(),
		streamtest.Event().ID("0002").Ledger(1).Build(),
		streamtest.Event().ID("0003").Ledger(1).Build(),
	} {
		if err := tx2.Emit(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx2.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-3", LastID: "0003"}); err != nil {
		t.Fatal(err)
	}
	if got := db.rowIDs("events"); len(got) != 3 {
		t.Errorf("rows after replay = %v, want 3 unique rows", got)
	}
}

func TestTimescaleTransactionalRollbackOnFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		set  func(*fakeTimescaleTxDB)
	}{
		{name: "copy failure", set: func(db *fakeTimescaleTxDB) { db.failCopy = true }},
		{name: "cursor failure", set: func(db *fakeTimescaleTxDB) { db.failUps = true }},
		{name: "commit failure", set: func(db *fakeTimescaleTxDB) { db.failApply = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newFakeTimescaleTxDB()
			s, err := sink.NewTimescaleWithDatabase(context.Background(), db, sink.TimescaleConfig{
				Table:               "events",
				NoHypertable:        true,
				TransactionalCursor: true,
				CursorKey:           "events/test",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()

			tx, err := s.BeginBatch(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.Emit(streamtest.Event().ID("0001").Ledger(1).Build()); err != nil {
				t.Fatal(err)
			}
			tc.set(db)
			err = tx.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-1", LastID: "0001"})
			if err == nil {
				t.Fatal("CommitWithCursor() error = nil, want injected failure")
			}
			if got := db.rowIDs("events"); len(got) != 0 {
				t.Errorf("rows after failed commit = %v, want none", got)
			}
			if _, ok := db.cursor("events/test"); ok {
				t.Error("cursor advanced after failed commit")
			}
			if db.rollbacks != 1 {
				t.Errorf("rollbacks = %d, want 1", db.rollbacks)
			}
			db.failCopy, db.failUps, db.failApply = false, false, false
			// A failed transaction must not wedge the sink; the next batch
			// can start and commit normally.
			tx2, err := s.BeginBatch(context.Background())
			if err != nil {
				t.Fatalf("BeginBatch() after rollback error = %v", err)
			}
			if err := tx2.Emit(streamtest.Event().ID("0001").Ledger(1).Build()); err != nil {
				t.Fatal(err)
			}
			if err := tx2.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-1", LastID: "0001"}); err != nil {
				t.Fatalf("CommitWithCursor() after rollback error = %v", err)
			}
			if got := db.rowIDs("events"); len(got) != 1 {
				t.Errorf("rows after recovery = %v, want 1", got)
			}
		})
	}
}

func TestTimescaleTransactionalCrashBeforeAndAfterCommit(t *testing.T) {
	t.Parallel()
	db := newFakeTimescaleTxDB()
	cfg := sink.TimescaleConfig{
		Table:               "events",
		NoHypertable:        true,
		TransactionalCursor: true,
		CursorKey:           "events/test",
	}
	// First process commits a batch, then disappears without flushing/closing.
	s1, err := sink.NewTimescaleWithDatabase(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := s1.BeginBatch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Emit(streamtest.Event().ID("0001").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	if err := tx.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-1", LastID: "0001"}); err != nil {
		t.Fatal(err)
	}
	// A restart against the same database recovers the committed cursor.
	s2, err := sink.NewTimescaleWithDatabase(context.Background(), db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	loaded, err := s2.LoadCursor(context.Background(), "events/test")
	if err != nil {
		t.Fatalf("LoadCursor() after restart error = %v", err)
	}
	if loaded.Cursor != "cur-1" || loaded.LastID != "0001" {
		t.Errorf("recovered cursor = %+v, want cur-1 / 0001", loaded)
	}

	// A crash before commit (injected commit failure) leaves neither rows nor
	// cursor behind.
	tx2, err := s2.BeginBatch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx2.Emit(streamtest.Event().ID("0002").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	db.failApply = true
	db.mu.Unlock()
	if err := tx2.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-2", LastID: "0002"}); err == nil {
		t.Fatal("CommitWithCursor() error = nil, want injected crash")
	}
	if got := db.rowIDs("events"); len(got) != 1 || got[0] != "0001" {
		t.Errorf("rows after pre-commit crash = %v, want [0001]", got)
	}
	loaded, err = s2.LoadCursor(context.Background(), "events/test")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Cursor != "cur-1" {
		t.Errorf("cursor after pre-commit crash = %q, want cur-1", loaded.Cursor)
	}
}

func TestTimescaleTransactionalLeaseFence(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0).UTC()
	db := newFakeTimescaleTxDB()
	db.lease = fakeLeaseRow{holder: "leader-a", epoch: 7, expires: now.Add(time.Minute)}
	s, err := sink.NewTimescaleWithDatabase(context.Background(), db, sink.TimescaleConfig{
		Table:               "events",
		NoHypertable:        true,
		TransactionalCursor: true,
		CursorKey:           "events/test",
		LeaseTable:          "prism_leases",
		LeaseName:           "prism-leader",
		Now:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	tx, err := s.BeginBatchWithFence(context.Background(), stream.FenceToken{Holder: "leader-a", Epoch: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Emit(streamtest.Event().ID("0001").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	if err := tx.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-1", LastID: "0001"}); err != nil {
		t.Fatalf("CommitWithCursor() with valid lease error = %v", err)
	}

	// Stale owner: the lease now belongs to another holder at a new epoch.
	db.mu.Lock()
	db.lease = fakeLeaseRow{holder: "leader-b", epoch: 8, expires: now.Add(time.Minute)}
	db.mu.Unlock()
	tx2, err := s.BeginBatchWithFence(context.Background(), stream.FenceToken{Holder: "leader-a", Epoch: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx2.Emit(streamtest.Event().ID("0002").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	err = tx2.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-2", LastID: "0002"})
	if !errors.Is(err, stream.ErrLeaseLost) {
		t.Fatalf("CommitWithCursor() stale lease error = %v, want ErrLeaseLost", err)
	}
	if got := db.rowIDs("events"); len(got) != 1 || got[0] != "0001" {
		t.Errorf("rows after stale lease commit = %v, want [0001]", got)
	}
	loaded, err := s.LoadCursor(context.Background(), "events/test")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Cursor != "cur-1" {
		t.Errorf("cursor after stale lease = %q, want cur-1", loaded.Cursor)
	}

	// Expired lease is also rejected.
	db.mu.Lock()
	db.lease = fakeLeaseRow{holder: "leader-a", epoch: 7, expires: now.Add(-time.Second)}
	db.mu.Unlock()
	tx3, err := s.BeginBatchWithFence(context.Background(), stream.FenceToken{Holder: "leader-a", Epoch: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx3.Emit(streamtest.Event().ID("0003").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	if err := tx3.CommitWithCursor(context.Background(), stream.CursorState{Key: "events/test", Cursor: "cur-3", LastID: "0003"}); !errors.Is(err, stream.ErrLeaseLost) {
		t.Fatalf("CommitWithCursor() expired lease error = %v, want ErrLeaseLost", err)
	}
}

func TestTimescaleTransactionalDisabledByDefault(t *testing.T) {
	t.Parallel()
	db := newFakeTimescaleTxDB()
	s, err := sink.NewTimescaleWithDatabase(context.Background(), db, sink.TimescaleConfig{Table: "events", NoHypertable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if s.TransactionalCursorEnabled() {
		t.Fatal("TransactionalCursorEnabled() = true by default, want opt-in false")
	}
	if _, err := s.BeginBatch(context.Background()); !errors.Is(err, sink.ErrTransactionalCursorDisabled) {
		t.Fatalf("BeginBatch() error = %v, want ErrTransactionalCursorDisabled", err)
	}
	// Ordinary buffered delivery still works.
	if err := s.Emit(streamtest.Event().ID("0001").Ledger(1).Build()); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := db.rowIDs("events"); len(got) != 1 {
		t.Errorf("non-transactional rows = %v, want 1", got)
	}

	// Transactional mode requires a transaction-capable database.
	if _, err := sink.NewTimescaleWithDatabase(context.Background(), plainTimescaleDB{}, sink.TimescaleConfig{
		Table: "events", NoHypertable: true, TransactionalCursor: true,
	}); err == nil {
		t.Fatal("transactional cursor with non-transactional database error = nil, want error")
	}
}

type plainTimescaleDB struct{}

func (plainTimescaleDB) Exec(context.Context, string) error { return nil }
func (plainTimescaleDB) CopyRows(context.Context, string, []string, [][]any) (int64, error) {
	return 0, nil
}
