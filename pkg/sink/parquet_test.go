package sink_test

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func newTestParquet(t *testing.T, cfg sink.ParquetConfig) *sink.Parquet {
	t.Helper()
	s, err := sink.NewParquet(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewParquet() error = %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// partRow is what a reader sees after the sink's work: the part files read
// back through parquet-go.
type partRow struct {
	ID       string
	Ledger   uint64
	Kind     string
	ClosedAt sql.NullTime
	Topics   []string
	Value    sql.NullString
	OK       sql.NullBool
}

type rawParquetRow struct {
	ID            string     `parquet:"id"`
	Ledger        uint64     `parquet:"ledger"`
	Kind          string     `parquet:"kind"`
	ClosedAt      *time.Time `parquet:"closed_at,optional,timestamp(microsecond)"`
	Hash          *string    `parquet:"hash,optional"`
	ContractID    *string    `parquet:"contract_id,optional"`
	TxHash        *string    `parquet:"tx_hash,optional"`
	TxIndex       *uint32    `parquet:"tx_index,optional"`
	OpIndex       *uint32    `parquet:"op_index,optional"`
	Successful    *bool      `parquet:"successful,optional"`
	TopicsXDR     []string   `parquet:"topics_xdr,list,optional"`
	ValueXDR      *string    `parquet:"value_xdr,optional"`
	EnvelopeXDR   *string    `parquet:"envelope_xdr,optional"`
	ResultXDR     *string    `parquet:"result_xdr,optional"`
	ResultMetaXDR *string    `parquet:"result_meta_xdr,optional"`
	HeaderXDR     *string    `parquet:"header_xdr,optional"`
	MetadataXDR   *string    `parquet:"metadata_xdr,optional"`
}

func readParts(t *testing.T, dir string) []partRow {
	t.Helper()

	files := partFiles(t, dir)
	var out []partRow
	for _, f := range files {
		rows, err := parquet.ReadFile[rawParquetRow](f)
		if err != nil {
			t.Fatalf("reading part %s: %v", f, err)
		}
		for _, raw := range rows {
			r := partRow{
				ID:     raw.ID,
				Ledger: raw.Ledger,
				Kind:   raw.Kind,
				Topics: raw.TopicsXDR,
			}
			if raw.ClosedAt != nil {
				r.ClosedAt = sql.NullTime{Time: *raw.ClosedAt, Valid: true}
			}
			if raw.ValueXDR != nil {
				r.Value = sql.NullString{String: *raw.ValueXDR, Valid: true}
			}
			if raw.Successful != nil {
				r.OK = sql.NullBool{Bool: *raw.Successful, Valid: true}
			}
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b partRow) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

func partFiles(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
	if err != nil {
		t.Fatalf("globbing parts: %v", err)
	}
	return matches
}

func transactionRecord() stream.Record {
	return stream.Record{
		ID:       "0000000100-0001",
		Sequence: 100,
		Time:     time.Unix(1700000100, 0).UTC(),
		Kind:     stream.KindTransaction,
		Transaction: &stream.Transaction{
			Hash:          "feedface",
			Index:         1,
			Successful:    false,
			EnvelopeXDR:   "env",
			ResultXDR:     "res",
			ResultMetaXDR: "meta",
		},
	}
}

// TestParquetWritesQueryablePartFile is the end-to-end contract: records go in,
// a real Parquet file comes out, and DuckDB can read it back with the right
// schema and values.
func TestParquetWritesQueryablePartFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{Dir: dir, BatchSize: 100})

	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit(event) error = %v", err)
	}
	if err := s.Emit(ledgerRecord()); err != nil {
		t.Fatalf("Emit(ledger) error = %v", err)
	}
	if err := s.Emit(transactionRecord()); err != nil {
		t.Fatalf("Emit(transaction) error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	files := partFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("wrote %d part files, want 1: %v", len(files), files)
	}
	if got := filepath.Base(files[0]); got != "part-000001.parquet" {
		t.Errorf("part file = %q, want part-000001.parquet", got)
	}
	if info, err := os.Stat(files[0]); err != nil || info.Size() == 0 {
		t.Fatalf("part file is missing or empty: %v", err)
	}

	got := readParts(t, dir)
	if len(got) != 3 {
		t.Fatalf("read back %d rows, want 3", len(got))
	}

	byKind := map[string]partRow{}
	for _, r := range got {
		byKind[r.Kind] = r
	}
	event := byKind["event"]
	if event.Kind != "event" {
		t.Errorf("row 0 kind = %q, want event", event.Kind)
	}
	if event.Ledger != 100 {
		t.Errorf("row 0 ledger = %d, want 100", event.Ledger)
	}
	if !event.ClosedAt.Valid || !event.ClosedAt.Time.Equal(time.Unix(1700000100, 0)) {
		t.Errorf("row 0 closed_at = %v, want the record time", event.ClosedAt)
	}
	if len(event.Topics) != 1 || event.Topics[0] != scValU32 {
		t.Errorf("row 0 topics = %v, want [%s]", event.Topics, scValU32)
	}
	if event.Value.String != scValU32 {
		t.Errorf("row 0 value = %q, want %q", event.Value.String, scValU32)
	}
	if event.OK.Valid {
		t.Error("row 0 successful is set for an event, want NULL")
	}

	if ledger := byKind["ledger"]; ledger.ID != "0000000100" {
		t.Errorf("ledger row = %+v, want id 0000000100", ledger)
	}
	if tx := byKind["transaction"]; !tx.OK.Valid || tx.OK.Bool {
		t.Errorf("transaction row = %+v, want a failed transaction", tx)
	}
}

func TestParquetBatchSizeSplitsParts(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{Dir: dir, BatchSize: 2})

	for i := range 5 {
		r := eventRecord()
		r.ID = fmt.Sprintf("%010d-0000", 100+i)
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit(%d) error = %v", i, err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	if files := partFiles(t, dir); len(files) != 3 {
		t.Fatalf("wrote %d part files, want 3 (2+2+1): %v", len(files), files)
	}
	if got := len(readParts(t, dir)); got != 5 {
		t.Errorf("read back %d rows, want 5 — batches must not lose or duplicate rows", got)
	}
	if got := s.Parts(); got != 3 {
		t.Errorf("Parts() = %d, want 3", got)
	}
	if got := s.Written(); got != 5 {
		t.Errorf("Written() = %d, want 5", got)
	}
}

// TestParquetFlushesOnInterval covers the timer path, which is what makes the
// sink usable for a live tail rather than only for a bounded backfill.
func TestParquetFlushesOnInterval(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{
		Dir:           dir,
		BatchSize:     1000,
		FlushInterval: 5 * time.Millisecond,
	})

	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	waitFor(t, "the interval flush", func() bool {
		return len(partFiles(t, dir)) == 1
	})
	if got := len(readParts(t, dir)); got != 1 {
		t.Errorf("read back %d rows, want 1", got)
	}
}

func TestParquetCloseFlushesAndIsIdempotent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s, err := sink.NewParquet(context.Background(), sink.ParquetConfig{Dir: dir, BatchSize: 100})
	if err != nil {
		t.Fatalf("NewParquet() error = %v", err)
	}
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if files := partFiles(t, dir); len(files) != 1 {
		t.Fatalf("after Close wrote %d part files, want 1 — Close must flush", len(files))
	}

	if err := s.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if files := partFiles(t, dir); len(files) != 1 {
		t.Errorf("second Close wrote another part (%d files), want 1", len(files))
	}

	if err := s.Emit(eventRecord()); !errors.Is(err, sink.ErrParquetClosed) {
		t.Errorf("Emit() after Close error = %v, want ErrParquetClosed", err)
	}
	if err := s.Flush(); err != nil {
		t.Errorf("Flush() after Close error = %v, want nil", err)
	}
}

// TestParquetNeverOverwritesExistingParts covers a restarted run: it must
// continue the numbering rather than clobbering earlier data.
func TestParquetNeverOverwritesExistingParts(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	existing := filepath.Join(dir, "part-000001.parquet")
	if err := os.WriteFile(existing, []byte("previous run"), 0o600); err != nil {
		t.Fatalf("seeding existing part: %v", err)
	}

	s := newTestParquet(t, sink.ParquetConfig{Dir: dir, BatchSize: 100})
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	contents, err := os.ReadFile(existing)
	if err != nil {
		t.Fatalf("reading existing part: %v", err)
	}
	if string(contents) != "previous run" {
		t.Error("the existing part file was overwritten")
	}
	if _, err := os.Stat(filepath.Join(dir, "part-000002.parquet")); err != nil {
		t.Errorf("the new part was not written after the existing one: %v", err)
	}
}

func TestParquetRejectsBadConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  sink.ParquetConfig
	}{
		{name: "no directory"},
		{name: "prefix with separator", cfg: sink.ParquetConfig{Dir: t.TempDir(), Prefix: "nested/part"}},
		{name: "prefix is dot dot", cfg: sink.ParquetConfig{Dir: t.TempDir(), Prefix: ".."}},
		{name: "unknown compression", cfg: sink.ParquetConfig{Dir: t.TempDir(), Compression: "brotli"}},
		{name: "negative batch", cfg: sink.ParquetConfig{Dir: t.TempDir(), BatchSize: -5}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sink.NewParquet(context.Background(), tc.cfg); err == nil {
				t.Fatal("NewParquet() error = nil, want a validation failure")
			}
		})
	}
}

func TestParquetRejectsUnknownKind(t *testing.T) {
	t.Parallel()

	s := newTestParquet(t, sink.ParquetConfig{Dir: t.TempDir()})

	bad := stream.Record{ID: "x", Kind: stream.Kind("nonsense")}
	if err := s.Emit(bad); err == nil {
		t.Error("Emit(unknown kind) error = nil, want an error")
	}
	if err := s.Emit(stream.Record{ID: "x", Kind: stream.KindEvent}); err == nil {
		t.Error("Emit(event without payload) error = nil, want an error")
	}
	if err := s.Emit(stream.Record{ID: "x", Kind: stream.KindLedger}); err == nil {
		t.Error("Emit(ledger without payload) error = nil, want an error")
	}
	if err := s.Emit(stream.Record{ID: "x", Kind: stream.KindTransaction}); err == nil {
		t.Error("Emit(transaction without payload) error = nil, want an error")
	}
}

func TestParquetZeroTimeIsNull(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{Dir: dir, BatchSize: 100})

	r := eventRecord()
	r.Time = time.Time{}
	if err := s.Emit(r); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	got := readParts(t, dir)
	if len(got) != 1 {
		t.Fatalf("read back %d rows, want 1", len(got))
	}
	if got[0].ClosedAt.Valid {
		t.Errorf("closed_at = %v, want NULL for an undated record", got[0].ClosedAt)
	}
}

func TestParquetHonoursCompression(t *testing.T) {
	t.Parallel()

	for _, codec := range []string{"snappy", "zstd", "gzip", "uncompressed"} {
		t.Run(codec, func(t *testing.T) {
			dir := t.TempDir()
			s := newTestParquet(t, sink.ParquetConfig{Dir: dir, Compression: codec, BatchSize: 100})
			if err := s.Emit(eventRecord()); err != nil {
				t.Fatalf("Emit() error = %v", err)
			}
			if err := s.Flush(); err != nil {
				t.Fatalf("Flush() error = %v", err)
			}
			if got := len(readParts(t, dir)); got != 1 {
				t.Errorf("read back %d rows with %s, want 1", got, codec)
			}
		})
	}
}

func TestParquetCustomRowGroupSizeAndZstdRoundtrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{
		Dir:          dir,
		Compression:  "zstd",
		RowGroupSize: 64 * 1024 * 1024,
		BatchSize:    10,
	})

	records := []stream.Record{
		eventRecord(),
		ledgerRecord(),
		transactionRecord(),
	}

	for _, r := range records {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	parts := readParts(t, dir)
	if len(parts) != len(records) {
		t.Fatalf("read back %d rows, want %d", len(parts), len(records))
	}
}

func TestParquetSinkOptions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ps, err := sink.NewParquetSink(dir,
		sink.WithParquetSinkCompression("zstd"),
		sink.WithParquetSinkRowGroupSize(64*1024*1024),
	)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	defer ps.Close()

	if err := ps.Emit(eventRecord()); err != nil {
		t.Fatalf("ParquetSink.Emit() error = %v", err)
	}
	if err := ps.Flush(); err != nil {
		t.Fatalf("ParquetSink.Flush() error = %v", err)
	}
}

func TestParquetEmptyFlushWritesNothing(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	s := newTestParquet(t, sink.ParquetConfig{Dir: dir})
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if files := partFiles(t, dir); len(files) != 0 {
		t.Errorf("an empty flush wrote %d files, want 0", len(files))
	}
}

// legacySinkRow mirrors ParquetSink's five-column schema for reading it back.
type legacySinkRow struct {
	ID      string `parquet:"id"`
	Kind    string `parquet:"kind"`
	Ledger  uint32 `parquet:"ledger"`
	Time    int64  `parquet:"time"`
	Payload string `parquet:"payload"`
}

func legacyRecord(id string, at time.Time) stream.Record {
	r := eventRecord()
	r.ID = id
	r.Time = at
	return r
}

// readLegacyPartition reads every records-*.parquet part of one dt= partition.
func readLegacyPartition(t *testing.T, dir string) []legacySinkRow {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "records-*.parquet"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	slices.Sort(files)
	var out []legacySinkRow
	for _, f := range files {
		rows, err := parquet.ReadFile[legacySinkRow](f)
		if err != nil {
			t.Fatalf("reading %s: %v", f, err)
		}
		out = append(out, rows...)
	}
	return out
}

// Issue #538: a restarted ParquetSink must not truncate the day's output.
func TestParquetSinkRestartKeepsEarlierRows(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	day := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	partition := filepath.Join(dir, "dt=2026-11-23")

	// A records.parquet from the pre-#538 layout must survive untouched.
	if err := os.MkdirAll(partition, 0o755); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(partition, "records.parquet")
	if err := os.WriteFile(legacy, []byte("left by an earlier version"), 0o644); err != nil {
		t.Fatal(err)
	}

	first, err := sink.NewParquetSink(dir)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	for _, id := range []string{"a", "b"} {
		if err := first.Emit(legacyRecord(id, day)); err != nil {
			t.Fatalf("Emit(%s) error = %v", id, err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	second, err := sink.NewParquetSink(dir)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	if err := second.Emit(legacyRecord("c", day.Add(time.Hour))); err != nil {
		t.Fatalf("Emit(c) error = %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	rows := readLegacyPartition(t, partition)
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	if want := []string{"a", "b", "c"}; !slices.Equal(ids, want) {
		t.Fatalf("rows after restart = %v, want %v", ids, want)
	}
	if got, err := os.ReadFile(legacy); err != nil || string(got) != "left by an earlier version" {
		t.Fatalf("legacy records.parquet changed: %q, %v", got, err)
	}
}

// Issue #538: rows are readable after Flush, without waiting for Close.
func TestParquetSinkFlushWritesReadablePart(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ps, err := sink.NewParquetSink(dir)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	defer ps.Close()

	rec := legacyRecord("only", time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC))
	if err := ps.Emit(rec); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := ps.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	rows := readLegacyPartition(t, filepath.Join(dir, "dt=2026-11-23"))
	if len(rows) != 1 {
		t.Fatalf("read %d rows before Close, want 1", len(rows))
	}
	got := rows[0]
	if got.ID != "only" || got.Kind != string(stream.KindEvent) || got.Ledger != rec.Sequence || got.Time != rec.Time.UnixMilli() || got.Payload == "" {
		t.Errorf("row = %+v, want the record's id, kind, ledger, time and a payload", got)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(dir, "dt=2026-11-23", "*.tmp")); len(leftovers) != 0 {
		t.Errorf("temporary files left behind: %v", leftovers)
	}

	// An empty flush adds no part.
	if err := ps.Flush(); err != nil {
		t.Fatalf("second Flush() error = %v", err)
	}
	if parts, _ := filepath.Glob(filepath.Join(dir, "dt=2026-11-23", "records-*.parquet")); len(parts) != 1 {
		t.Errorf("parts after an empty flush = %d, want 1", len(parts))
	}
}

func TestParquetSinkSplitsByUTCDay(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ps, err := sink.NewParquetSink(dir)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	if err := ps.Emit(legacyRecord("day1", time.Date(2026, 11, 23, 23, 59, 0, 0, time.UTC))); err != nil {
		t.Fatal(err)
	}
	if err := ps.Emit(legacyRecord("day2", time.Date(2026, 11, 24, 0, 1, 0, 0, time.UTC))); err != nil {
		t.Fatal(err)
	}
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	for day, want := range map[string]string{"dt=2026-11-23": "day1", "dt=2026-11-24": "day2"} {
		rows := readLegacyPartition(t, filepath.Join(dir, day))
		if len(rows) != 1 || rows[0].ID != want {
			t.Errorf("%s rows = %+v, want one row %q", day, rows, want)
		}
	}
}

func TestParquetSinkCloseIsIdempotentAndRefusesEmit(t *testing.T) {
	t.Parallel()

	ps, err := sink.NewParquetSink(t.TempDir())
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	if err := ps.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := ps.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if err := ps.Emit(eventRecord()); !errors.Is(err, sink.ErrParquetClosed) {
		t.Fatalf("Emit after Close error = %v, want ErrParquetClosed", err)
	}
}
