# Transactional TimescaleDB cursor

The TimescaleDB/PostgreSQL sink can commit each page of records and the stream
cursor in **one database transaction** (`--timescale-transactional-cursor`).
This closes the crash window between writing records and saving cursor state
for streams whose only delivery target is the database.

The feature is opt-in. Without the flag, the sink behaves exactly as before:
buffered `COPY` batches and the ordinary cursor store (`--pg-dsn`) or state file
(`--state-file`).

- [Enabling it](#enabling-it)
- [How a page commits](#how-a-page-commits)
- [Cursor storage and startup restore](#cursor-storage-and-startup-restore)
- [Delivery guarantees](#delivery-guarantees)
- [HA leases and fencing](#ha-leases-and-fencing)
- [Failure and crash behaviour](#failure-and-crash-behaviour)
- [CLI and Go API](#cli-and-go-api)
- [Limitations](#limitations)

---

## Enabling it

```sh
prism events --from 100 --follow \
  --timescale-dsn "$PRISM_TIMESCALE_DSN" \
  --timescale-transactional-cursor
```

The cursor key defaults to the same derived key used by the PostgreSQL cursor
store, so streams with different filters or commands do not share a row.
Override it with `--timescale-cursor-key`.

The pgx database adapter (`pgxDatabase`) implements the transactional
extension (`TimescaleTxDatabase` and `TimescaleCursorLoader`). The transactional
cursor table is created during sink setup if it does not exist.

## How a page commits

For each fetched page, the tailer calls `TransactionalSink.BeginBatch` (or
`BeginBatchWithFence` when HA is configured), emits every accepted record into
the returned transaction, then calls `CommitWithCursor(ctx, cursorState)` with
the page cursor and last record ID. The Timescale transaction:

1. writes the page's rows into a temporary staging table with `COPY` and merges
   them with `INSERT ... ON CONFLICT DO NOTHING` (unchanged idempotent behavior);
2. upserts the cursor row (`name`, `cursor`, `last_id`, `updated_at`);
3. when a PostgreSQL HA lease fence is configured, verifies the lease row still
   belongs to this holder at the expected epoch and is unexpired **inside the
   same transaction**;
4. commits once.

If any step fails, the transaction is rolled back and the tailer does not update
its in-memory cursor. Nothing from that page is visible in the database.

## Cursor storage and startup restore

Cursor rows live beside the records in the same database, in `prism_cursors` by
default (the same schema as `stream.PGCursorStore`):

```sql
CREATE TABLE IF NOT EXISTS "prism_cursors" (
    name       TEXT        PRIMARY KEY,
    cursor     TEXT        NOT NULL,
    last_id    TEXT        NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
)
```

`--timescale-cursor-table` selects another plain table identifier.

On startup the tailer checks the transactional sink's loader first and restores
`Cursor` and `LastID` from the committed row. If no row exists yet
(`stream.ErrNoCursor`), a separately configured cursor store (for example
`--pg-dsn`) is still consulted, preserving compatibility for deployments
migrating to the transactional backend. A real load error stops the run.

## Delivery guarantees

For records written **only** to this Timescale database:

- **Committed batch + cursor are durable together.** Once `CommitWithCursor`
  returns nil, both the rows and the cursor are durable.
- **Crash before commit** leaves neither rows nor cursor; a restart refetches
  the same page.
- **Crash after commit** resumes after the committed cursor; the closed batch is
  not fetched again.
- **No duplicates or gaps** for successfully committed pages. Replayed records
  are also upserted by primary key, so an operator rewind or race with a stale
  process cannot create duplicate rows.
- **Stopping mid-page** (for example with `--limit`) commits only the emitted
  records and advances the cursor at most to the last persisted record ID, not
  to the page boundary.

This is **not** a claim of exactly-once side effects across the whole pipeline.
If a MultiSink writes the same records to stdout, webhooks, brokers or object
storage, those outputs remain at-least-once and are committed/delivered outside
the database transaction. A crash after the database commit but before another
output completes can duplicate or lose that side output; use idempotent
receivers keyed on the record ID. Ordinary non-transactional mode still relies
on idempotent upserts and is at-least-once, not exactly-once.

## HA leases and fencing

- **One leader fetches.** With any HA backend, only the lease holder runs the
  fetch loop, so two instances do not independently advance the same cursor.
- **Pre-commit leadership check.** The tailer checks that it still leads and
  that the lease epoch has not changed before beginning a batch and again
  immediately before commit. If leadership was lost, it rolls back and returns
  `stream.ErrLeaseLost`; the cursor is not advanced.
- **Same-database fencing (PostgreSQL HA).** When `--ha-backend postgres` is
  active, the CLI configures the sink with the PostgreSQL lease table
  (`--ha-pg-table`) and lease name (`--ha-lease-name`). `BeginBatchWithFence`
  receives the holder and epoch, and the commit transaction re-checks the lease
  row with `SELECT … WHERE name = $1 AND holder = $2 AND epoch = $3 AND
  expires_at > $4`. A stale leader whose lease expired or was taken over is
  rejected even if its local election state has not noticed yet. The lease row
  read and the cursor update share the same PostgreSQL transaction and row
  locks; the lease table must be in the same database as the sink. No second
  fencing system is needed for this case.
- **Other HA backends (file, Redis, Kubernetes).** The lease and the cursor are
  not in one transaction. Prism enforces the pre-commit leadership/epoch check,
  but a leader paused exactly between that check and commit can still race with
  a new leader's lease acquisition. Use `--ha-backend postgres` together with
  `--timescale-transactional-cursor` when you need database-enforced fencing,
  or rely on idempotent primary-key upserts for the small overlap window.
- Transactional cursor mode cannot be combined with `--sink-fanout-async` or a
  write-ahead log; the CLI/tailer rejects the combination.

## Failure and crash behaviour

| Situation | Rows | Cursor | Restart behaviour |
|---|---|---|---|
| `Emit`/encoding failure | none (rolled back) | unchanged | refetch page |
| `COPY` or cursor upsert failure | none (rolled back) | unchanged | refetch page |
| Commit failure / connection lost before commit | none | unchanged | refetch page |
| Process crash before commit | none | unchanged | refetch page |
| Process crash after commit | committed | committed | resume after cursor |
| Lease lost before commit | none (rolled back) | unchanged | standby/new leader resumes |
| Stale lease rejected by in-transaction fence | none (rolled back) | unchanged | new leader resumes |

Tests use a transactional fake database and a fake transactional sink to inject
copy/cursor/commit failures, simulate restarts against the same store, verify
partial-page cursor handling, and exercise lease loss and stale-leader fencing.
Real PostgreSQL/Timescale integration tests run only when their external DSN
environment is configured.

## CLI and Go API

| Flag | Default | Description |
|---|---|---|
| `--timescale-transactional-cursor` | `false` | opt in to atomic page+cursor commits |
| `--timescale-cursor-table` | `prism_cursors` | cursor table (plain identifier) |
| `--timescale-cursor-key` | derived stream key | cursor row key |

Go API:

```go
s, err := sink.NewTimescale(ctx, dsn, sink.TimescaleConfig{
    TransactionalCursor: true,
    CursorTable:         "prism_cursors",
    CursorKey:           "events/my-stream",
    LeaseTable:          "prism_leases", // optional in-transaction fence
    LeaseName:           "prism-leader",
})
tx, err := s.BeginBatch(ctx) // or BeginBatchWithFence for HA
// tx.Emit(record) ...
// tx.CommitWithCursor(ctx, stream.CursorState{...})
```

The tailer integrates through the existing `stream.TransactionalSink` and
`stream.TransactionalCursorLoader` interfaces. `sink.MultiSink` delegates the
transaction and cursor to its first transactional child (other children receive
records through their ordinary `Emit`), so the standard CLI stdout + Timescale
combination works with transactional cursor enabled.

## Limitations

- Requires the pgx-backed Timescale sink; custom `TimescaleDatabase`
  implementations must also implement `TimescaleTxDatabase` and
  `TimescaleCursorLoader`.
- A page is one transaction. Very large `--page-limit` values can hold a larger
  transaction open than the non-transactional batch size.
- HA enforcement beyond the pre-commit check is database-enforced only for the
  PostgreSQL HA backend using the same database as the sink.
- At-least-once delivery to other sinks in a MultiSink is unchanged.
