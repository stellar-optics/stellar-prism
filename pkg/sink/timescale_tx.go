package sink

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// DefaultTimescaleCursorKey is the cursor row used when neither the tailer's
// StoreKey nor TimescaleConfig.CursorKey names one.
const DefaultTimescaleCursorKey = "timescale"

// ErrTransactionalCursorDisabled is returned by Timescale.BeginBatch when the
// sink was not configured with TransactionalCursor enabled.
var ErrTransactionalCursorDisabled = errors.New("timescale: transactional cursor is disabled")

// TimescaleTx is an open PostgreSQL transaction that can write record rows,
// persist a cursor and check an HA lease fence before committing.
type TimescaleTx interface {
	// CopyRows inserts rows, returning how many were written. A failure must
	// leave the transaction unusable and the caller rolls it back.
	CopyRows(ctx context.Context, table string, columns []string, rows [][]any) (int64, error)
	// UpsertCursor writes or updates the cursor row inside this transaction.
	UpsertCursor(ctx context.Context, table, key string, state stream.CursorState) error
	// CheckLease reports whether the lease row still belongs to holder at
	// epoch and has not expired at now.
	CheckLease(ctx context.Context, table, name, holder string, epoch uint64, now time.Time) (bool, error)
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// TimescaleTxDatabase is the transactional extension of TimescaleDatabase.
// A database must implement it for TransactionalCursor to work.
type TimescaleTxDatabase interface {
	BeginTx(ctx context.Context) (TimescaleTx, error)
}

// TimescaleCursorLoader is the read side of the transactional cursor store.
// A database must implement it for the tailer to restore a cursor on startup.
type TimescaleCursorLoader interface {
	LoadCursor(ctx context.Context, table, key string) (stream.CursorState, error)
}

// TransactionalCursorEnabled reports whether transactional cursor mode is on.
func (t *Timescale) TransactionalCursorEnabled() bool { return t.cfg.TransactionalCursor }

// BeginBatch starts a PostgreSQL transaction for one page of records. The
// returned transaction commits records and the cursor together.
func (t *Timescale) BeginBatch(ctx context.Context) (stream.Tx, error) {
	return t.beginBatch(ctx, nil)
}

// BeginBatchWithFence starts a transactional batch tagged with the HA lease
// term. When LeaseTable is configured the lease row is revalidated inside the
// commit transaction, preventing a stale leader from advancing the cursor.
func (t *Timescale) BeginBatchWithFence(ctx context.Context, fence stream.FenceToken) (stream.Tx, error) {
	return t.beginBatch(ctx, &fence)
}

func (t *Timescale) beginBatch(ctx context.Context, fence *stream.FenceToken) (stream.Tx, error) {
	if !t.cfg.TransactionalCursor {
		return nil, ErrTransactionalCursorDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrTimescaleClosed
	}
	if t.pendingErr != nil {
		err := t.pendingErr
		t.pendingErr = nil
		t.mu.Unlock()
		return nil, err
	}
	if t.txOpen {
		t.mu.Unlock()
		return nil, errors.New("timescale: a transactional batch is already open")
	}
	t.txOpen = true
	t.mu.Unlock()

	txdb, ok := t.db.(TimescaleTxDatabase)
	if !ok {
		t.clearTxOpen()
		return nil, errors.New("timescale: database does not support transactions for transactional cursor")
	}
	tx, err := txdb.BeginTx(ctx)
	if err != nil {
		t.clearTxOpen()
		return nil, fmt.Errorf("timescale: beginning batch transaction: %w", err)
	}
	return &timescaleTx{sink: t, tx: tx, fence: fence}, nil
}

func (t *Timescale) clearTxOpen() {
	t.mu.Lock()
	t.txOpen = false
	t.mu.Unlock()
}

func (t *Timescale) recordTxCommit(rows int64) {
	t.mu.Lock()
	t.written += rows
	t.flushes++
	t.txOpen = false
	t.mu.Unlock()
}

// LoadCursor restores the cursor persisted alongside records in the same
// database. It returns stream.ErrNoCursor when the key has not been saved.
func (t *Timescale) LoadCursor(ctx context.Context, key string) (stream.CursorState, error) {
	if !t.cfg.TransactionalCursor {
		return stream.CursorState{}, ErrTransactionalCursorDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if key == "" {
		key = t.cfg.CursorKey
	}
	if key == "" {
		key = DefaultTimescaleCursorKey
	}
	loader, ok := t.db.(TimescaleCursorLoader)
	if !ok {
		return stream.CursorState{}, errors.New("timescale: database does not support loading a transactional cursor")
	}
	return loader.LoadCursor(ctx, t.cfg.CursorTable, key)
}

// timescaleTx buffers one page's rows and commits them with the cursor.
type timescaleTx struct {
	sink   *Timescale
	tx     TimescaleTx
	fence  *stream.FenceToken
	rows   [][]any
	closed bool
}

var _ stream.RollbackTx = (*timescaleTx)(nil)

// Emit converts a record to a row and stages it in this transaction. Nothing
// is written to the database until CommitWithCursor.
func (tx *timescaleTx) Emit(r stream.Record) error {
	if tx.closed {
		return errors.New("timescale: transaction is already finished")
	}
	row, err := timescaleRow(r)
	if err != nil {
		return err
	}
	tx.rows = append(tx.rows, row)
	return nil
}

// CommitWithCursor writes the staged rows, optionally verifies the HA lease
// fence, upserts the cursor row, and commits all of it in one transaction.
// Any failure rolls the transaction back so neither rows nor cursor advance.
func (tx *timescaleTx) CommitWithCursor(ctx context.Context, cursor stream.CursorState) (err error) {
	if tx.closed {
		return errors.New("timescale: transaction is already finished")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	fail := func(cause error) error {
		tx.closed = true
		rbErr := tx.tx.Rollback(context.WithoutCancel(ctx))
		tx.sink.clearTxOpen()
		if rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) && !errors.Is(rbErr, sql.ErrTxDone) {
			return errors.Join(cause, fmt.Errorf("timescale: rollback: %w", rbErr))
		}
		return cause
	}

	if tx.fence != nil && tx.sink.cfg.LeaseTable != "" {
		ok, leaseErr := tx.tx.CheckLease(ctx, tx.sink.cfg.LeaseTable, tx.sink.cfg.LeaseName, tx.fence.Holder, tx.fence.Epoch, tx.sink.clockNow())
		if leaseErr != nil {
			return fail(fmt.Errorf("timescale: checking HA lease fence: %w", leaseErr))
		}
		if !ok {
			return fail(fmt.Errorf("timescale: %w", stream.ErrLeaseLost))
		}
	}
	if len(tx.rows) > 0 {
		n, copyErr := tx.tx.CopyRows(ctx, tx.sink.cfg.Table, timescaleColumns, tx.rows)
		if copyErr != nil {
			return fail(fmt.Errorf("timescale: writing %d rows to %s: %w", len(tx.rows), tx.sink.cfg.Table, copyErr))
		}
		if n != int64(len(tx.rows)) {
			return fail(fmt.Errorf("timescale: wrote %d of %d rows to %s", n, len(tx.rows), tx.sink.cfg.Table))
		}
	}
	key := cursor.Key
	if key == "" {
		key = tx.sink.cfg.CursorKey
	}
	if key == "" {
		key = DefaultTimescaleCursorKey
	}
	if err := tx.tx.UpsertCursor(ctx, tx.sink.cfg.CursorTable, key, cursor); err != nil {
		return fail(fmt.Errorf("timescale: persisting cursor %q: %w", key, err))
	}
	if err := tx.tx.Commit(ctx); err != nil {
		return fail(fmt.Errorf("timescale: committing batch: %w", err))
	}
	tx.closed = true
	tx.sink.recordTxCommit(int64(len(tx.rows)))
	return nil
}

// Rollback discards the staged rows and ends the transaction. It is safe to
// call after a failed commit that already rolled the transaction back.
func (tx *timescaleTx) Rollback(ctx context.Context) error {
	if tx.closed {
		return nil
	}
	tx.closed = true
	if ctx == nil {
		ctx = context.Background()
	}
	err := tx.tx.Rollback(ctx)
	tx.sink.clearTxOpen()
	if errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}

func (t *Timescale) clockNow() time.Time {
	if t.cfg.Now != nil {
		return t.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

// createCursorTableSQL returns the transactional cursor table DDL. It matches
// stream.PGCursorStore's schema so existing tooling and queries keep working.
func createCursorTableSQL(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS "%s" (
    name       TEXT        PRIMARY KEY,
    cursor     TEXT        NOT NULL,
    last_id    TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
)`, table)
}

// pgxDatabase transactional methods.
func (d pgxDatabase) BeginTx(ctx context.Context) (TimescaleTx, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &pgxTx{tx: tx}, nil
}

// LoadCursor reads a cursor row from PostgreSQL.
func (d pgxDatabase) LoadCursor(ctx context.Context, table, key string) (stream.CursorState, error) {
	if key == "" {
		return stream.CursorState{}, errors.New("timescale: cursor key must not be empty")
	}
	ident, err := parsePGCursorIdent(table)
	if err != nil {
		return stream.CursorState{}, err
	}
	var st stream.CursorState
	err = d.pool.QueryRow(ctx,
		`SELECT cursor, last_id, updated_at FROM `+ident+` WHERE name = $1`, key).
		Scan(&st.Cursor, &st.LastID, &st.UpdatedAt)
	switch {
	case errors.Is(err, sql.ErrNoRows), errors.Is(err, pgx.ErrNoRows):
		return stream.CursorState{}, fmt.Errorf("cursor %q: %w", key, stream.ErrNoCursor)
	case err != nil:
		return stream.CursorState{}, fmt.Errorf("timescale: loading cursor %q: %w", key, err)
	}
	return st, nil
}

func parsePGCursorIdent(table string) (string, error) {
	id, err := parseTableName(table)
	if err != nil {
		return "", err
	}
	if len(id) != 1 {
		return "", fmt.Errorf("timescale: cursor table %q must be a plain identifier", table)
	}
	return id.Sanitize(), nil
}

type pgxTx struct {
	tx pgx.Tx
}

func (t *pgxTx) CopyRows(ctx context.Context, table string, columns []string, rows [][]any) (int64, error) {
	return copyRowsPG(ctx, t.tx, table, columns, rows)
}

func (t *pgxTx) UpsertCursor(ctx context.Context, table, key string, state stream.CursorState) error {
	if key == "" {
		return errors.New("timescale: cursor key must not be empty")
	}
	ident, err := parsePGCursorIdent(table)
	if err != nil {
		return err
	}
	now := state.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, err = t.tx.Exec(ctx, `INSERT INTO `+ident+` (name, cursor, last_id, updated_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (name) DO UPDATE SET cursor = EXCLUDED.cursor, last_id = EXCLUDED.last_id, updated_at = EXCLUDED.updated_at`,
		key, state.Cursor, state.LastID, now)
	if err != nil {
		return fmt.Errorf("timescale: upserting cursor %q: %w", key, err)
	}
	return nil
}

func (t *pgxTx) CheckLease(ctx context.Context, table, name, holder string, epoch uint64, now time.Time) (bool, error) {
	id, err := parseTableName(table)
	if err != nil {
		return false, err
	}
	if len(id) != 1 {
		return false, fmt.Errorf("timescale: lease table %q must be a plain identifier", table)
	}
	if name == "" {
		name = stream.DefaultPGLeaseName
	}
	var one int
	err = t.tx.QueryRow(ctx,
		`SELECT 1 FROM `+id.Sanitize()+` WHERE name = $1 AND holder = $2 AND epoch = $3 AND expires_at > $4`,
		name, holder, int64(epoch), now).Scan(&one)
	switch {
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

func (t *pgxTx) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

func (t *pgxTx) Rollback(ctx context.Context) error {
	err := t.tx.Rollback(ctx)
	if errors.Is(err, pgx.ErrTxClosed) {
		return nil
	}
	return err
}
