package sink

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // pure-Go SQLite driver; keeps CGO_ENABLED=0 builds working

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// Defaults for the embedded SQLite sink.
const (
	// DefaultSQLiteTable is the table records are written to.
	DefaultSQLiteTable = "prism_records"
	// DefaultSQLiteBatchSize is the number of records committed per transaction.
	DefaultSQLiteBatchSize = 100
	// DefaultSQLiteFlushInterval bounds how long a partial batch waits.
	DefaultSQLiteFlushInterval = 2 * time.Second
	// DefaultSQLiteFlushTimeout bounds a single batch transaction.
	DefaultSQLiteFlushTimeout = 30 * time.Second
	// SQLiteSchemaVersion is the current schema version.
	SQLiteSchemaVersion = 1
)

// sqliteDriverName is the database/sql driver registered by modernc.org/sqlite.
const sqliteDriverName = "sqlite"

// ErrSQLiteClosed is returned by Emit once the sink has been closed.
var ErrSQLiteClosed = errors.New("sqlite: sink is closed")

// SQLiteConfig configures the embedded SQLite sink.
//
// The zero value is not usable: Path must name a database file (or use
// ":memory:" for a temporary local database).
type SQLiteConfig struct {
	// Path is the SQLite database file. Parent directories must exist.
	Path string
	// Table is the destination table. It must be a plain SQL identifier.
	// Defaults to DefaultSQLiteTable.
	Table string
	// BatchSize is how many records are written per transaction. Defaults to
	// DefaultSQLiteBatchSize.
	BatchSize int
	// FlushInterval bounds how long a partial batch waits before a timed
	// flush. Defaults to DefaultSQLiteFlushInterval.
	FlushInterval time.Duration
	// FlushTimeout bounds a single write transaction. Defaults to
	// DefaultSQLiteFlushTimeout.
	FlushTimeout time.Duration
	// RetentionMaxAge deletes records whose ledger close time is older than
	// this duration. Zero keeps records indefinitely.
	RetentionMaxAge time.Duration
	// RetentionMaxRecords keeps at most this many newest records. Zero keeps
	// all records.
	RetentionMaxRecords int64
	// Now is injectable for deterministic retention tests. Nil means time.Now.
	Now func() time.Time
}

func (c SQLiteConfig) withDefaults() SQLiteConfig {
	if c.Table == "" {
		c.Table = DefaultSQLiteTable
	}
	if c.BatchSize == 0 {
		c.BatchSize = DefaultSQLiteBatchSize
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = DefaultSQLiteFlushInterval
	}
	if c.FlushTimeout == 0 {
		c.FlushTimeout = DefaultSQLiteFlushTimeout
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

func (c SQLiteConfig) validate() error {
	if strings.TrimSpace(c.Path) == "" {
		return errors.New("sqlite: a database path is required (--sink-sqlite)")
	}
	if c.BatchSize < 0 {
		return fmt.Errorf("sqlite: batch size must not be negative, got %d", c.BatchSize)
	}
	if c.FlushInterval < 0 {
		return fmt.Errorf("sqlite: flush interval must not be negative, got %s", c.FlushInterval)
	}
	if c.FlushTimeout < 0 {
		return fmt.Errorf("sqlite: flush timeout must not be negative, got %s", c.FlushTimeout)
	}
	if c.RetentionMaxAge < 0 {
		return fmt.Errorf("sqlite: retention max age must not be negative, got %s", c.RetentionMaxAge)
	}
	if c.RetentionMaxRecords < 0 {
		return fmt.Errorf("sqlite: retention max records must not be negative, got %d", c.RetentionMaxRecords)
	}
	if !validIdentifier(c.Table) {
		return fmt.Errorf("sqlite: table %q is not a valid identifier", c.Table)
	}
	return nil
}

// SQLiteSink writes records to an embedded SQLite database using the pure-Go
// modernc.org/sqlite driver, so it builds with CGO_ENABLED=0 on every
// supported platform. It enables WAL mode, upserts by record ID for
// idempotency, and can prune old records with configurable retention.
type SQLiteSink struct {
	db     *sql.DB
	ownsDB bool
	cfg    SQLiteConfig

	mu         sync.Mutex
	rows       [][]any
	pendingErr error
	closed     bool
	written    int64
	flushes    int
	pruned     int64

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

var _ stream.Sink = (*SQLiteSink)(nil)

// NewSQLite opens (or creates) the SQLite database at cfg.Path, applies
// migrations, enables WAL mode, and starts the background flusher.
func NewSQLite(ctx context.Context, cfg SQLiteConfig) (*SQLiteSink, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	db, err := sql.Open(sqliteDriverName, cfg.Path)
	if err != nil {
		return nil, fmt.Errorf("sqlite: opening %s: %w", cfg.Path, err)
	}
	// A single connection keeps :memory: databases coherent and serializes
	// writes; WAL still lets separate readers observe committed batches.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqlite: connecting to %s: %w", cfg.Path, err)
	}
	s, err := newSQLite(ctx, db, true, cfg)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// NewSQLiteWithDB returns a sink over an existing *sql.DB, which the caller
// owns and must keep open until Close has returned. The database must be a
// SQLite connection from the modernc driver.
func NewSQLiteWithDB(ctx context.Context, db *sql.DB, cfg SQLiteConfig) (*SQLiteSink, error) {
	if db == nil {
		return nil, errors.New("sqlite: a *sql.DB is required")
	}
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return newSQLite(ctx, db, false, cfg)
}

func newSQLite(ctx context.Context, db *sql.DB, ownsDB bool, cfg SQLiteConfig) (*SQLiteSink, error) {
	if err := configureSQLite(ctx, db, cfg.Path); err != nil {
		return nil, err
	}
	if err := migrateSQLite(ctx, db, cfg.Table); err != nil {
		return nil, err
	}
	s := &SQLiteSink{
		db:     db,
		ownsDB: ownsDB,
		cfg:    cfg,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go s.run()
	return s, nil
}

func configureSQLite(ctx context.Context, db *sql.DB, path string) error {
	// WAL is a property of the database file. For :memory: SQLite reports
	// "memory" and the PRAGMA is a harmless no-op.
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode=WAL`); err != nil {
		return fmt.Errorf("sqlite: enabling WAL on %s: %w", path, err)
	}
	for _, pragma := range []string{
		`PRAGMA busy_timeout=5000`,
		`PRAGMA synchronous=NORMAL`,
		`PRAGMA foreign_keys=ON`,
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("sqlite: applying %s: %w", pragma, err)
		}
	}
	return nil
}

// sqliteMigrations are applied in order and recorded in
// prism_schema_migrations. Append new steps instead of editing old ones.
var sqliteMigrations = []struct {
	version int
	name    string
	stmts   func(table string) []string
}{
	{
		version: 1,
		name:    "create records table",
		stmts: func(table string) []string {
			q := quoteSQLiteIdentifier(table)
			return []string{
				`CREATE TABLE IF NOT EXISTS prism_schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT    NOT NULL,
    applied_at TEXT    NOT NULL
)`,
				`CREATE TABLE IF NOT EXISTS ` + q + ` (
    id              TEXT    PRIMARY KEY,
    ledger          INTEGER NOT NULL,
    kind            TEXT    NOT NULL,
    closed_at       TEXT,
    closed_at_ns    INTEGER,
    hash            TEXT,
    contract_id     TEXT,
    tx_hash         TEXT,
    tx_index        INTEGER,
    op_index        INTEGER,
    successful      INTEGER,
    topics_xdr      TEXT,
    value_xdr       TEXT,
    envelope_xdr    TEXT,
    result_xdr      TEXT,
    result_meta_xdr TEXT,
    header_xdr      TEXT,
    metadata_xdr    TEXT,
    payload         TEXT    NOT NULL,
    inserted_at     TEXT    NOT NULL
)`,
				`CREATE INDEX IF NOT EXISTS ` + quoteSQLiteIdentifier("idx_"+table+"_ledger") + ` ON ` + q + ` (ledger)`,
				`CREATE INDEX IF NOT EXISTS ` + quoteSQLiteIdentifier("idx_"+table+"_contract") + ` ON ` + q + ` (contract_id)`,
				`CREATE INDEX IF NOT EXISTS ` + quoteSQLiteIdentifier("idx_"+table+"_closed_at") + ` ON ` + q + ` (closed_at_ns)`,
			}
		},
	},
}

func quoteSQLiteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// migrateSQLite applies pending schema migrations in one transaction.
func migrateSQLite(ctx context.Context, db *sql.DB, table string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: beginning migration: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS prism_schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT    NOT NULL,
    applied_at TEXT    NOT NULL
)`); err != nil {
		return fmt.Errorf("sqlite: creating migration table: %w", err)
	}

	var current int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM prism_schema_migrations`).Scan(&current); err != nil {
		return fmt.Errorf("sqlite: reading schema version: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for _, m := range sqliteMigrations {
		if m.version <= current {
			continue
		}
		for _, stmt := range m.stmts(table) {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("sqlite: migration %d (%s): %w", m.version, m.name, err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO prism_schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			m.version, m.name, now); err != nil {
			return fmt.Errorf("sqlite: recording migration %d: %w", m.version, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: committing migrations: %w", err)
	}
	committed = true
	return nil
}

// SchemaVersion returns the highest applied migration version.
func (s *SQLiteSink) SchemaVersion(ctx context.Context) (int, error) {
	var version int
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM prism_schema_migrations`).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("sqlite: reading schema version: %w", err)
	}
	return version, nil
}

// Emit implements stream.Sink, buffering a flattened row and committing the
// batch once it reaches BatchSize.
func (s *SQLiteSink) Emit(r stream.Record) error {
	row, err := sqliteRow(r, s.cfg.Now())
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrSQLiteClosed
	}
	if s.pendingErr != nil {
		err := s.pendingErr
		s.pendingErr = nil
		return err
	}
	s.rows = append(s.rows, row)
	if len(s.rows) < s.cfg.BatchSize {
		return nil
	}
	return s.flushLocked(context.Background())
}

// EmitBatch implements stream.BatchSink.
func (s *SQLiteSink) EmitBatch(records []stream.Record) error {
	for _, r := range records {
		if err := s.Emit(r); err != nil {
			return err
		}
	}
	return nil
}

// Flush implements stream.Sink, committing buffered rows immediately.
func (s *SQLiteSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	err := s.flushLocked(context.Background())
	if err == nil {
		s.pendingErr = nil
	}
	return err
}

// Close flushes pending rows, stops the background flusher and closes the
// database it opened. It is safe to call more than once.
func (s *SQLiteSink) Close() error {
	s.closeOnce.Do(func() {
		close(s.stop)
		<-s.done

		s.mu.Lock()
		s.closed = true
		err := s.flushLocked(context.Background())
		s.mu.Unlock()

		if s.ownsDB {
			err = errors.Join(err, s.db.Close())
		}
		s.closeErr = err
	})
	return s.closeErr
}

// Written returns how many records have been committed.
func (s *SQLiteSink) Written() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written
}

// Flushes returns how many batch transactions have succeeded.
func (s *SQLiteSink) Flushes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushes
}

// Pruned returns how many records retention has removed.
func (s *SQLiteSink) Pruned() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pruned
}

func (s *SQLiteSink) run() {
	defer close(s.done)
	ticker := time.NewTicker(s.cfg.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			if err := s.flushLocked(context.Background()); err != nil && s.pendingErr == nil {
				s.pendingErr = err
			}
			s.mu.Unlock()
		}
	}
}

var sqliteColumns = []string{
	"id", "ledger", "kind", "closed_at", "closed_at_ns", "hash", "contract_id",
	"tx_hash", "tx_index", "op_index", "successful", "topics_xdr", "value_xdr",
	"envelope_xdr", "result_xdr", "result_meta_xdr", "header_xdr", "metadata_xdr",
	"payload", "inserted_at",
}

// sqliteRow flattens a record into the column order used by sqliteColumns.
func sqliteRow(r stream.Record, now time.Time) ([]any, error) {
	payload, err := MarshalRecord(r, true)
	if err != nil {
		return nil, fmt.Errorf("sqlite: encoding record %s: %w", r.ID, err)
	}
	row := make([]any, len(sqliteColumns))
	row[0] = r.ID
	row[1] = int64(r.Sequence)
	row[2] = string(r.Kind)
	if !r.Time.IsZero() {
		utc := r.Time.UTC()
		row[3] = utc.Format(time.RFC3339Nano)
		row[4] = utc.UnixNano()
	}
	switch r.Kind {
	case stream.KindEvent:
		e := r.Event
		if e == nil {
			return nil, fmt.Errorf("sqlite: event record %s has no payload", r.ID)
		}
		row[6] = nullString(e.ContractID)
		row[7] = nullString(e.TxHash)
		row[8] = int64(e.TxIndex)
		row[9] = int64(e.OpIndex)
		if len(e.TopicXDR) > 0 {
			topics, err := json.Marshal(e.TopicXDR)
			if err != nil {
				return nil, fmt.Errorf("sqlite: encoding topics for %s: %w", r.ID, err)
			}
			row[11] = string(topics)
		}
		row[12] = nullString(e.ValueXDR)
	case stream.KindLedger:
		c := r.Close
		if c == nil {
			return nil, fmt.Errorf("sqlite: ledger record %s has no payload", r.ID)
		}
		row[5] = nullString(c.Hash)
		row[16] = nullString(c.HeaderXDR)
		row[17] = nullString(c.MetadataXDR)
	case stream.KindTransaction:
		tx := r.Transaction
		if tx == nil {
			return nil, fmt.Errorf("sqlite: transaction record %s has no payload", r.ID)
		}
		row[7] = nullString(tx.Hash)
		row[8] = int64(tx.Index)
		row[10] = boolToSQLite(tx.Successful)
		row[13] = nullString(tx.EnvelopeXDR)
		row[14] = nullString(tx.ResultXDR)
		row[15] = nullString(tx.ResultMetaXDR)
	default:
		// Other record kinds still have the full JSON payload, so local
		// analytics can query them without losing data.
	}
	row[18] = string(payload)
	row[19] = now.UTC().Format(time.RFC3339Nano)
	return row, nil
}

func boolToSQLite(v bool) int {
	if v {
		return 1
	}
	return 0
}

// flushLocked writes buffered rows, applies retention, and commits in one
// transaction. On failure nothing is committed and the rows stay buffered.
func (s *SQLiteSink) flushLocked(ctx context.Context) error {
	if len(s.rows) == 0 && s.cfg.RetentionMaxAge <= 0 && s.cfg.RetentionMaxRecords <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.FlushTimeout)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: beginning batch transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	table := quoteSQLiteIdentifier(s.cfg.Table)
	if len(s.rows) > 0 {
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(sqliteColumns)), ",")
		cols := make([]string, len(sqliteColumns))
		for i, c := range sqliteColumns {
			cols[i] = quoteSQLiteIdentifier(c)
		}
		updates := make([]string, 0, len(sqliteColumns)-1)
		for _, c := range sqliteColumns[1:] {
			updates = append(updates, quoteSQLiteIdentifier(c)+"=excluded."+quoteSQLiteIdentifier(c))
		}
		stmt := fmt.Sprintf(
			`INSERT INTO %s (%s) VALUES (%s) ON CONFLICT(id) DO UPDATE SET %s`,
			table, strings.Join(cols, ", "), placeholders, strings.Join(updates, ", "))
		prepared, err := tx.PrepareContext(ctx, stmt)
		if err != nil {
			return fmt.Errorf("sqlite: preparing upsert: %w", err)
		}
		for _, row := range s.rows {
			if _, err := prepared.ExecContext(ctx, row...); err != nil {
				_ = prepared.Close()
				return fmt.Errorf("sqlite: upsert into %s: %w", s.cfg.Table, err)
			}
		}
		if err := prepared.Close(); err != nil {
			return fmt.Errorf("sqlite: closing upsert statement: %w", err)
		}
	}

	removed, err := s.pruneTx(ctx, tx)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlite: committing batch: %w", err)
	}
	committed = true

	s.written += int64(len(s.rows))
	if len(s.rows) > 0 {
		s.flushes++
	}
	s.pruned += removed
	for i := range s.rows {
		s.rows[i] = nil
	}
	s.rows = nil
	return nil
}

// pruneTx deletes rows outside the configured retention bounds.
func (s *SQLiteSink) pruneTx(ctx context.Context, tx *sql.Tx) (int64, error) {
	if s.cfg.RetentionMaxAge <= 0 && s.cfg.RetentionMaxRecords <= 0 {
		return 0, nil
	}
	table := quoteSQLiteIdentifier(s.cfg.Table)
	var removed int64
	if s.cfg.RetentionMaxAge > 0 {
		cutoff := s.cfg.Now().UTC().Add(-s.cfg.RetentionMaxAge).UnixNano()
		res, err := tx.ExecContext(ctx,
			`DELETE FROM `+table+` WHERE closed_at_ns IS NOT NULL AND closed_at_ns < ?`, cutoff)
		if err != nil {
			return 0, fmt.Errorf("sqlite: applying retention max age: %w", err)
		}
		n, _ := res.RowsAffected()
		removed += n
	}
	if s.cfg.RetentionMaxRecords > 0 {
		res, err := tx.ExecContext(ctx,
			`DELETE FROM `+table+` WHERE id NOT IN (
    SELECT id FROM `+table+` ORDER BY ledger DESC, id DESC LIMIT ?
)`, s.cfg.RetentionMaxRecords)
		if err != nil {
			return 0, fmt.Errorf("sqlite: applying retention max records: %w", err)
		}
		n, _ := res.RowsAffected()
		removed += n
	}
	return removed, nil
}

// Prune applies the configured retention policy immediately, even when no new
// rows are pending.
func (s *SQLiteSink) Prune(ctx context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrSQLiteClosed
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("sqlite: beginning prune: %w", err)
	}
	removed, err := s.pruneTx(ctx, tx)
	if err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("sqlite: committing prune: %w", err)
	}
	s.pruned += removed
	return removed, nil
}
