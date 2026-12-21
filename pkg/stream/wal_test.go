package stream

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWALReplayAndCommit(t *testing.T) {
	t.Parallel()

	w, err := OpenWAL(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	if err = w.Append(Record{ID: "0000000001-0000000000"}); err != nil {
		t.Fatal(err)
	}
	got, err := w.Replay()
	if err != nil || len(got) != 1 || got[0].ID != "0000000001-0000000000" {
		t.Fatalf("Replay() = %#v, err = %v", got, err)
	}
	if err = w.Commit(); err != nil {
		t.Fatal(err)
	}
	got, err = w.Replay()
	if err != nil || len(got) != 0 {
		t.Fatalf("Replay() after Commit = %#v, err = %v", got, err)
	}
}

func TestWALReplayToleratesTruncatedFinalLine(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	var warnings []string
	w, err := OpenWALWithOptions(dir, WALOptions{
		OnWarn: func(msg string) {
			warnings = append(warnings, msg)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	if err := w.AppendBatch([]Record{
		{ID: "0000000001-0000000000", Sequence: 1},
		{ID: "0000000002-0000000000", Sequence: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a torn write at the end of pending.jsonl (process killed mid-write).
	path := filepath.Join(dir, "pending.jsonl")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"ID":"0000000003-0000000000","Seq`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and replay: should recover the 2 complete records, warn, and truncate the torn tail.
	w2, err := OpenWALWithOptions(dir, WALOptions{
		OnWarn: func(msg string) {
			warnings = append(warnings, msg)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Close() }()

	got, err := w2.Replay()
	if err != nil {
		t.Fatalf("Replay() error = %v", err)
	}
	if len(got) != 2 || got[0].ID != "0000000001-0000000000" || got[1].ID != "0000000002-0000000000" {
		t.Fatalf("Replay() = %#v, want 2 complete records", got)
	}
	if len(warnings) == 0 || !strings.Contains(warnings[0], "truncated") {
		t.Fatalf("warnings = %v, want a warning about truncating the torn trailing record", warnings)
	}

	// A second Replay should succeed with no new warnings because the torn tail was truncated.
	warnings = nil
	got2, err := w2.Replay()
	if err != nil {
		t.Fatalf("second Replay() error = %v", err)
	}
	if len(got2) != 2 {
		t.Fatalf("second Replay() len = %d, want 2", len(got2))
	}
	if len(warnings) != 0 {
		t.Fatalf("second Replay() logged unexpected warnings: %v", warnings)
	}
}

func TestWALReplayFailsOnMiddleCorruption(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "pending.jsonl")
	content := "{\"ID\":\"0000000001-0000000000\",\"Sequence\":1}\n" +
		"{corrupt middle line\n" +
		"{\"ID\":\"0000000003-0000000000\",\"Sequence\":3}\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	if _, err := w.Replay(); err == nil {
		t.Fatal("Replay() error = nil for corruption in the middle of the WAL, want error")
	}
}

func TestWALAppendBatchSingleFsyncPerPage(t *testing.T) {
	t.Parallel()

	w, err := OpenWAL(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	page := make([]Record, 100)
	for i := range page {
		page[i] = Record{
			ID:       fmt.Sprintf("%010d-0000000000", i+1),
			Sequence: uint32(i + 1),
		}
	}
	if err := w.AppendBatch(page); err != nil {
		t.Fatal(err)
	}
	if got := w.SyncCount(); got != 1 {
		t.Fatalf("SyncCount() = %d after 100-record AppendBatch, want 1", got)
	}
}

type walTestSource struct {
	pages []Batch
	idx   int
}

func (s *walTestSource) Name() string                       { return "wal-test" }
func (s *walTestSource) CursorLedger(string) (uint32, bool) { return 0, false }
func (s *walTestSource) Fetch(context.Context, string) (Batch, error) {
	if s.idx >= len(s.pages) {
		return Batch{}, nil
	}
	b := s.pages[s.idx]
	s.idx++
	return b, nil
}

type walTestSink struct {
	records   []Record
	failFlush bool
}

func (s *walTestSink) Emit(r Record) error {
	s.records = append(s.records, r)
	return nil
}

func (s *walTestSink) Flush() error {
	if s.failFlush {
		return errors.New("simulated crash before commit")
	}
	return nil
}

// TestWALCrashBetweenAppendAndCommitReplaysExactlyOnce simulates a crash
// between WAL append and commit (sink flush fails before Commit), then
// restarts a new Tailer against the same WAL directory and verifies the page
// is replayed and delivered exactly once to the sink.
func TestWALCrashBetweenAppendAndCommitReplaysExactlyOnce(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	page1 := []Record{
		{ID: "0000000100-0000000001", Sequence: 100},
		{ID: "0000000101-0000000001", Sequence: 101},
	}
	page2 := []Record{
		{ID: "0000000102-0000000001", Sequence: 102},
		{ID: "0000000103-0000000001", Sequence: 103},
	}

	// Run 1: WAL appends page 1 (ledger 100 released by reorder buffer when
	// ledger 101 arrives), sink fails on flush (simulating a crash between
	// WAL.AppendBatch and WAL.Commit).
	wal1, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	src1 := &walTestSource{
		pages: []Batch{
			{Records: page1, NextCursor: "c1", Latest: 101, Full: true},
			{Records: page2, NextCursor: "c2", Latest: 103, Full: false},
		},
	}
	sink1 := &walTestSink{failFlush: true}
	tailer1, tErr := NewTailer(src1, sink1, Options{WAL: wal1})
	if tErr != nil {
		t.Fatal(tErr)
	}
	err = tailer1.Run(context.Background())
	if err == nil {
		t.Fatal("Run 1 expected simulated crash error, got nil")
	}
	_ = wal1.Close()

	// Run 2: restart with a fresh healthy sink and the same WAL directory.
	// The WAL replays the uncommitted records first, then the source replays
	// from the beginning; deduplication ensures each record reaches sink2
	// exactly once.
	wal2, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wal2.Close() }()

	src2 := &walTestSource{
		pages: []Batch{
			{Records: page1, NextCursor: "c1", Latest: 101, Full: true},
			{Records: page2, NextCursor: "c2", Latest: 103, Full: false},
		},
	}
	sink2 := &walTestSink{}
	tailer2, tErr2 := NewTailer(src2, sink2, Options{WAL: wal2})
	if tErr2 != nil {
		t.Fatal(tErr2)
	}
	if err := tailer2.Run(context.Background()); err != nil {
		t.Fatalf("Run 2 error = %v", err)
	}

	wantIDs := []string{
		"0000000100-0000000001",
		"0000000101-0000000001",
		"0000000102-0000000001",
		"0000000103-0000000001",
	}
	if len(sink2.records) != len(wantIDs) {
		t.Fatalf("Run 2 delivered %d records, want %d (%#v)", len(sink2.records), len(wantIDs), sink2.records)
	}
	for i, want := range wantIDs {
		if sink2.records[i].ID != want {
			t.Errorf("record %d ID = %q, want %q", i, sink2.records[i].ID, want)
		}
	}

	// WAL must be empty after clean completion.
	remaining, err := wal2.Replay()
	if err != nil || len(remaining) != 0 {
		t.Fatalf("WAL after clean run = %#v, err = %v", remaining, err)
	}
}

func BenchmarkWALAppendBatch(b *testing.B) {
	w, err := OpenWAL(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	const pageSize = 100
	page := make([]Record, pageSize)
	for i := range page {
		page[i] = Record{
			ID:       fmt.Sprintf("%010d-0000000000", i+1),
			Sequence: uint32(i + 1),
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.AppendBatch(page); err != nil {
			b.Fatal(err)
		}
		if err := w.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	// Each iteration does 1 sync in AppendBatch + 1 sync in Commit = 2 syncs
	// per 100-record page (0.02 syncs/record, never per-record fsync).
	if got, want := w.SyncCount(), int64(b.N*2); got != want {
		b.Fatalf("SyncCount() = %d, want %d", got, want)
	}
}
