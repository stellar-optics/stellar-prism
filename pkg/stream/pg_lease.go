package stream

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// DefaultPGLeaseTable is the table PGLeaseBackend writes to when no other is
// configured.
const DefaultPGLeaseTable = "prism_leases"

// DefaultPGLeaseName is the lease row key used when none is configured.
const DefaultPGLeaseName = "prism-leader"

// PGLeaseConfig configures a PGLeaseBackend.
type PGLeaseConfig struct {
	// Table is the PostgreSQL table holding lease rows. It must be a plain SQL
	// identifier. Defaults to DefaultPGLeaseTable.
	Table string
	// Name identifies the lease row within Table. Defaults to
	// DefaultPGLeaseName.
	Name string
	// Clock is injectable for tests. Defaults to RealClock.
	Clock Clock
}

// PGLeaseBackend implements LeaseBackend using a PostgreSQL row with atomic
// conditional UPDATE takeover and monotonic epoch fencing.
//
// The backend does not own the *sql.DB it is given; opening and closing the
// pool is the caller's responsibility.
type PGLeaseBackend struct {
	db    *sql.DB
	name  string
	clock Clock

	createQuery  string
	insertQuery  string
	takeoverSQL  string
	renewQuery   string
	releaseQuery string
	readQuery    string
}

// NewPGLeaseBackend returns a PostgreSQL-backed LeaseBackend over db.
// Call EnsureSchema before first use to create the lease table if needed.
func NewPGLeaseBackend(db *sql.DB, cfg PGLeaseConfig) (*PGLeaseBackend, error) {
	if db == nil {
		return nil, errors.New("postgres lease backend: a *sql.DB is required")
	}
	table := cfg.Table
	if table == "" {
		table = DefaultPGLeaseTable
	}
	if len(table) > maxSQLIdentifierLen {
		return nil, fmt.Errorf(
			"postgres lease backend: table name %q exceeds the %d-byte identifier limit",
			table, maxSQLIdentifierLen)
	}
	if !sqlIdentifier.MatchString(table) {
		return nil, fmt.Errorf(
			"postgres lease backend: table name %q is not a plain SQL identifier", table)
	}
	name := cfg.Name
	if name == "" {
		name = DefaultPGLeaseName
	}
	clock := cfg.Clock
	if clock == nil {
		clock = RealClock{}
	}

	quoted := `"` + table + `"`
	return &PGLeaseBackend{
		db:    db,
		name:  name,
		clock: clock,
		createQuery: `CREATE TABLE IF NOT EXISTS ` + quoted + ` (
    name        TEXT        PRIMARY KEY,
    holder      TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL,
    renewed_at  TIMESTAMPTZ NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL
)`,
		insertQuery: `INSERT INTO ` + quoted + ` (name, holder, epoch, acquired_at, renewed_at, expires_at)
VALUES ($1, $2, 1, $3, $3, $4)
ON CONFLICT (name) DO NOTHING`,
		takeoverSQL: `UPDATE ` + quoted + `
SET holder = $2, epoch = epoch + 1, acquired_at = $3, renewed_at = $3, expires_at = $4
WHERE name = $1 AND expires_at <= $3
RETURNING holder, epoch, acquired_at, renewed_at, expires_at`,
		renewQuery: `UPDATE ` + quoted + `
SET renewed_at = $4, expires_at = $5
WHERE name = $1 AND holder = $2 AND epoch = $3 AND expires_at > $4
RETURNING holder, epoch, acquired_at, renewed_at, expires_at`,
		releaseQuery: `UPDATE ` + quoted + `
SET expires_at = $4
WHERE name = $1 AND holder = $2 AND epoch = $3`,
		readQuery: `SELECT holder, epoch, acquired_at, renewed_at, expires_at FROM ` + quoted + ` WHERE name = $1`,
	}, nil
}

// EnsureSchema creates the lease table if it does not already exist.
func (b *PGLeaseBackend) EnsureSchema(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := b.db.ExecContext(ctx, b.createQuery); err != nil {
		return fmt.Errorf("creating lease table: %w", err)
	}
	return nil
}

// Acquire attempts to claim the lease row if it does not exist or has expired.
func (b *PGLeaseBackend) Acquire(ctx context.Context, holder string, ttl time.Duration) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()
	expiresAt := now.Add(ttl)

	res, err := b.db.ExecContext(ctx, b.insertQuery, b.name, holder, now, expiresAt)
	if err != nil {
		return LeaseRecord{}, false, fmt.Errorf("postgres lease insert: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 1 {
		return LeaseRecord{
			Holder:     holder,
			Epoch:      1,
			AcquiredAt: now,
			RenewedAt:  now,
			ExpiresAt:  expiresAt,
		}, true, nil
	}

	var rec LeaseRecord
	var epoch int64
	err = b.db.QueryRowContext(ctx, b.takeoverSQL, b.name, holder, now, expiresAt).
		Scan(&rec.Holder, &epoch, &rec.AcquiredAt, &rec.RenewedAt, &rec.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return LeaseRecord{}, false, nil
	}
	if err != nil {
		return LeaseRecord{}, false, fmt.Errorf("postgres lease takeover: %w", err)
	}
	rec.Epoch = uint64(epoch)
	return rec, true, nil
}

// Renew extends expires_at if holder and epoch still match an unexpired lease.
func (b *PGLeaseBackend) Renew(ctx context.Context, holder string, epoch uint64, ttl time.Duration) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()
	expiresAt := now.Add(ttl)

	var rec LeaseRecord
	var gotEpoch int64
	err := b.db.QueryRowContext(ctx, b.renewQuery, b.name, holder, int64(epoch), now, expiresAt).
		Scan(&rec.Holder, &gotEpoch, &rec.AcquiredAt, &rec.RenewedAt, &rec.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return LeaseRecord{}, false, nil
	}
	if err != nil {
		return LeaseRecord{}, false, fmt.Errorf("postgres lease renew: %w", err)
	}
	rec.Epoch = uint64(gotEpoch)
	return rec, true, nil
}

// Release marks the lease expired immediately so a standby can take over
// without waiting for TTL while preserving the monotonic epoch counter.
func (b *PGLeaseBackend) Release(ctx context.Context, holder string, epoch uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()
	if _, err := b.db.ExecContext(ctx, b.releaseQuery, b.name, holder, int64(epoch), now); err != nil {
		return fmt.Errorf("postgres lease release: %w", err)
	}
	return nil
}

// Read returns the current lease row, if present.
func (b *PGLeaseBackend) Read(ctx context.Context) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var rec LeaseRecord
	var epoch int64
	err := b.db.QueryRowContext(ctx, b.readQuery, b.name).
		Scan(&rec.Holder, &epoch, &rec.AcquiredAt, &rec.RenewedAt, &rec.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return LeaseRecord{}, false, nil
	}
	if err != nil {
		return LeaseRecord{}, false, fmt.Errorf("postgres lease read: %w", err)
	}
	rec.Epoch = uint64(epoch)
	return rec, true, nil
}
