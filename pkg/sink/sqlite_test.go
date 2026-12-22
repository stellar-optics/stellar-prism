package sink_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/sink/sinktest"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func openSQLiteTestDB(t *testing.T, cfg sink.SQLiteConfig) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", cfg.Path)
	if err != nil {
		t.Fatalf("opening sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestSQLiteInitializationAndSchemaMigrations(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "analytics.db")
	s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: path})
	if err != nil {
		t.Fatalf("NewSQLite() error = %v", err)
	}
	defer func() { _ = s.Close() }()

	version, err := s.SchemaVersion(context.Background())
	if err != nil {
		t.Fatalf("SchemaVersion() error = %v", err)
	}
	if version != sink.SQLiteSchemaVersion {
		t.Fatalf("schema version = %d, want %d", version, sink.SQLiteSchemaVersion)
	}
	db := openSQLiteTestDB(t, sink.SQLiteConfig{Path: path})
	var journal string
	if err := db.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
		t.Fatalf("reading journal_mode: %v", err)
	}
	if !strings.EqualFold(journal, "wal") {
		t.Errorf("journal_mode = %q, want wal", journal)
	}

	// A second open must not re-run or fail migrations.
	s2, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: path})
	if err != nil {
		t.Fatalf("second NewSQLite() error = %v", err)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	var migrations int
	if err := db.QueryRow(`SELECT count(*) FROM prism_schema_migrations`).Scan(&migrations); err != nil {
		t.Fatalf("counting migrations: %v", err)
	}
	if migrations != 1 {
		t.Errorf("migration rows = %d, want 1", migrations)
	}
}

func TestSQLiteInsertUpsertAndIdempotency(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "records.db")
	s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: path, BatchSize: 2})
	if err != nil {
		t.Fatalf("NewSQLite() error = %v", err)
	}
	defer func() { _ = s.Close() }()

	e := eventRecord()
	if err := s.Emit(e); err != nil {
		t.Fatalf("Emit(event) error = %v", err)
	}
	if err := s.Emit(e); err != nil {
		t.Fatalf("Emit(duplicate) error = %v", err)
	}
	if err := s.Emit(ledgerRecord()); err != nil {
		t.Fatalf("Emit(ledger) error = %v", err)
	}
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit(repeat after flush) error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if got := s.Written(); got != 4 {
		t.Errorf("Written() = %d, want 4 accepted rows", got)
	}

	db := openSQLiteTestDB(t, sink.SQLiteConfig{Path: path})
	var rows int
	if err := db.QueryRow(`SELECT count(*) FROM prism_records`).Scan(&rows); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	if rows != 2 {
		t.Fatalf("row count = %d, want 2 (duplicates upserted by id)", rows)
	}
	var contract, topics, payload string
	if err := db.QueryRow(`SELECT contract_id, topics_xdr, payload FROM prism_records WHERE id = ?`, e.ID).
		Scan(&contract, &topics, &payload); err != nil {
		t.Fatalf("reading event row: %v", err)
	}
	if contract != e.Event.ContractID {
		t.Errorf("contract_id = %q, want %q", contract, e.Event.ContractID)
	}
	if !strings.Contains(topics, "AAAAAwAAAAc=") {
		t.Errorf("topics_xdr = %q, want encoded topics", topics)
	}
	if !strings.Contains(payload, `"kind":"event"`) {
		t.Errorf("payload = %q, want decoded record JSON", payload)
	}
}

func TestSQLiteReopenPersistsRecords(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "persist.db")
	s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: path})
	if err != nil {
		t.Fatalf("NewSQLite() error = %v", err)
	}
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	s2, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: path})
	if err != nil {
		t.Fatalf("reopen NewSQLite() error = %v", err)
	}
	defer func() { _ = s2.Close() }()
	if err := s2.Emit(ledgerRecord()); err != nil {
		t.Fatalf("Emit() after reopen error = %v", err)
	}
	if err := s2.Flush(); err != nil {
		t.Fatalf("Flush() after reopen error = %v", err)
	}
	db := openSQLiteTestDB(t, sink.SQLiteConfig{Path: path})
	var rows int
	if err := db.QueryRow(`SELECT count(*) FROM prism_records`).Scan(&rows); err != nil {
		t.Fatalf("counting rows: %v", err)
	}
	if rows != 2 {
		t.Errorf("rows after reopen = %d, want 2", rows)
	}
}

func TestSQLiteRetention(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "retention.db")
	now := time.Unix(1_700_000_500, 0).UTC()
	s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{
		Path:                path,
		RetentionMaxAge:     time.Hour,
		RetentionMaxRecords: 2,
		Now:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSQLite() error = %v", err)
	}
	defer func() { _ = s.Close() }()

	old := eventRecord()
	old.ID = "0000000001"
	old.Time = now.Add(-3 * time.Hour)
	fresh := eventRecord()
	fresh.ID = "0000000002"
	fresh.Time = now.Add(-10 * time.Minute)
	fresh2 := eventRecord()
	fresh2.ID = "0000000003"
	fresh2.Time = now.Add(-5 * time.Minute)
	fresh3 := eventRecord()
	fresh3.ID = "0000000004"
	fresh3.Time = now.Add(-time.Minute)
	for _, r := range []stream.Record{old, fresh, fresh2, fresh3} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit(%s) error = %v", r.ID, err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if got := s.Pruned(); got < 2 {
		t.Errorf("Pruned() = %d, want at least 2", got)
	}
	db := openSQLiteTestDB(t, sink.SQLiteConfig{Path: path})
	rows, err := db.Query(`SELECT id FROM prism_records ORDER BY id`)
	if err != nil {
		t.Fatalf("querying retention: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if len(ids) != 2 {
		t.Fatalf("retained ids = %v, want 2 newest records", ids)
	}
	if ids[0] == "0000000001" {
		t.Errorf("old record survived retention: %v", ids)
	}
}

func TestSQLiteInvalidConfiguration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  sink.SQLiteConfig
	}{
		{name: "blank path", cfg: sink.SQLiteConfig{Path: "  "}},
		{name: "negative batch", cfg: sink.SQLiteConfig{Path: "x.db", BatchSize: -1}},
		{name: "negative interval", cfg: sink.SQLiteConfig{Path: "x.db", FlushInterval: -time.Second}},
		{name: "negative retention age", cfg: sink.SQLiteConfig{Path: "x.db", RetentionMaxAge: -time.Second}},
		{name: "negative retention records", cfg: sink.SQLiteConfig{Path: "x.db", RetentionMaxRecords: -1}},
		{name: "invalid table", cfg: sink.SQLiteConfig{Path: "x.db", Table: "bad;table"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sink.NewSQLite(context.Background(), tc.cfg); err == nil {
				t.Fatal("NewSQLite() error = nil, want a validation failure")
			}
		})
	}
}

func TestSQLiteConformance(t *testing.T) {
	sinktest.Run(t, func(t *testing.T) stream.Sink {
		s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: filepath.Join(t.TempDir(), "conformance.db")})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
}

func TestSQLiteErrorHandling(t *testing.T) {
	t.Parallel()
	s, err := sink.NewSQLite(context.Background(), sink.SQLiteConfig{Path: filepath.Join(t.TempDir(), "errors.db")})
	if err != nil {
		t.Fatalf("NewSQLite() error = %v", err)
	}
	bad := eventRecord()
	bad.Kind = "unknown"
	if err := s.Emit(bad); err == nil {
		t.Fatal("Emit(unknown kind) error = nil, want an error")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := s.Emit(eventRecord()); !errors.Is(err, sink.ErrSQLiteClosed) {
		t.Errorf("Emit after Close error = %v, want ErrSQLiteClosed", err)
	}
	if _, err := s.Prune(context.Background()); !errors.Is(err, sink.ErrSQLiteClosed) {
		t.Errorf("Prune after Close error = %v, want ErrSQLiteClosed", err)
	}
}
