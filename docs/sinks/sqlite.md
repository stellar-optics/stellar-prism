# SQLite sink

The SQLite sink (`pkg/sink/sqlite.go`) writes records to an embedded relational
database for local analytics, debugging and development. It uses the pure-Go
`modernc.org/sqlite` driver, so it builds with `CGO_ENABLED=0` on every
supported platform and needs no external database server.

- [Quick start](#quick-start)
- [Flags and Go API](#flags-and-go-api)
- [Schema and migrations](#schema-and-migrations)
- [WAL, batching and lifecycle](#wal-batching-and-lifecycle)
- [Idempotency and retention](#idempotency-and-retention)
- [Example analytics queries](#example-analytics-queries)
- [CGO-disabled builds](#cgo-disabled-builds)

---

## Quick start

```sh
prism events --from 100 --follow \
  --sink-sqlite ./prism-analytics.db
```

The sink is an additional output: stdout keeps its normal formatted stream and
the SQLite database receives the same records in parallel. The parent
directory must exist. The database file and `prism_records` table are created
on first use.

## Flags and Go API

| Flag | Default | Description |
|---|---|---|
| `--sink-sqlite` | — | SQLite database path; enables the sink |
| `--sink-sqlite-table` | `prism_records` | destination table (plain identifier) |
| `--sink-sqlite-batch-size` | `100` | records committed per SQLite transaction |
| `--sink-sqlite-flush-interval` | `2s` | flush a partial batch after this interval |
| `--sink-sqlite-flush-timeout` | `30s` | timeout for one write transaction |
| `--sink-sqlite-retention-max-age` | `0` | delete records with `closed_at` older than this duration (0 keeps all) |
| `--sink-sqlite-retention-max-records` | `0` | keep at most this many newest records by `ledger DESC, id DESC` (0 keeps all) |

Go library use:

```go
s, err := sink.NewSQLite(ctx, sink.SQLiteConfig{
    Path:                "prism-analytics.db",
    RetentionMaxAge:     7 * 24 * time.Hour,
    RetentionMaxRecords: 1_000_000,
})
if err != nil {
    return err
}
defer s.Close()

// s implements stream.Sink, so it can be passed to stream.NewTailer or wrapped
// in sink.NewMultiSink alongside other outputs.
```

`NewSQLiteWithDB` accepts an existing `*sql.DB` for tests or for sharing a
connection configured by the caller.

## Schema and migrations

Migrations are tracked in `prism_schema_migrations` and applied in order inside
a transaction. Version 1 creates the destination table with one row per record:

| Column | Type | Notes |
|---|---|---|
| `id` | TEXT PRIMARY KEY | record ID; duplicate emits upsert this row |
| `ledger` | INTEGER | ledger sequence |
| `kind` | TEXT | `event`, `ledger`, `transaction`, ... |
| `closed_at` | TEXT (RFC3339Nano UTC) | record timestamp when present |
| `closed_at_ns` | INTEGER | record timestamp in Unix nanoseconds (used for age retention) |
| `hash` | TEXT | ledger hash |
| `contract_id` | TEXT | event/storage-change contract ID |
| `tx_hash` | TEXT | transaction/event transaction hash |
| `tx_index` | INTEGER | transaction index |
| `op_index` | INTEGER | operation index |
| `successful` | INTEGER (0/1) | transaction success flag |
| `topics_xdr` | TEXT | JSON array of base64 topics |
| `value_xdr` | TEXT | base64 value XDR |
| `envelope_xdr`, `result_xdr`, `result_meta_xdr` | TEXT | transaction XDR |
| `header_xdr`, `metadata_xdr` | TEXT | ledger XDR |
| `payload` | TEXT | complete decoded JSON record, as written by `--json` |
| `inserted_at` | TEXT (RFC3339Nano UTC) | time the row was upserted |

Indexes are created on `ledger`, `contract_id` and `closed_at_ns`.

Use `payload` with SQLite's `json_extract` for kind-specific decoded fields
without a migration:

```sql
SELECT json_extract(payload, '$.contract') AS contract,
       json_extract(payload, '$.value') AS value
FROM prism_records
WHERE kind = 'event'
LIMIT 10;
```

Existing rows are never deleted by migrations. `SchemaVersion(ctx)` reports the
applied version (`sink.SQLiteSchemaVersion`, currently 1).

## WAL, batching and lifecycle

Every connection enables `PRAGMA journal_mode=WAL`, `PRAGMA busy_timeout=5000`
and `PRAGMA synchronous=NORMAL`. WAL lets a reader (for example the `sqlite3`
shell or an analytics tool) query a consistent snapshot while the sink writes.

`Emit` buffers rows and commits when the batch fills, when the flush interval
elapses, or on `Flush`/`Close`. A failed transaction leaves the buffer in place
and is returned to the caller; the sink does not silently drop a batch. `Close`
flushes, stops the background timer, and closes the database exactly once.
Reopening the same path continues with the existing data and schema version.

## Idempotency and retention

Writes use `INSERT ... ON CONFLICT(id) DO UPDATE`, so replaying a record (for
example after a restart) updates the existing row instead of duplicating it.
`Written()` counts accepted rows (including upserts) and `Pruned()` counts rows
deleted by retention.

Retention runs after each successful write transaction:

- `RetentionMaxAge` removes rows whose `closed_at` is older than
  `now - maxAge`. Rows without a timestamp are kept.
- `RetentionMaxRecords` keeps the newest N rows ordered by `ledger DESC` and
  deletes older ones.
- `Prune(ctx)` runs the same retention rules on demand.

Retention is local housekeeping, not a delivery guarantee: pruning never
affects the stream cursor.

## Example analytics queries

Count events by contract over the last day:

```sql
SELECT contract_id, count(*) AS events
FROM prism_records
WHERE kind = 'event'
  AND closed_at >= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day')
GROUP BY contract_id
ORDER BY events DESC;
```

Event throughput per ledger (last 100 ledgers present):

```sql
SELECT ledger, count(*) AS events
FROM prism_records
WHERE kind = 'event'
GROUP BY ledger
ORDER BY ledger DESC
LIMIT 100;
```

Top decoded topics for one contract using the JSON payload:

```sql
SELECT json_extract(topic.value, '$') AS topic, count(*) AS n
FROM prism_records,
     json_each(prism_records.payload, '$.topics') AS topic
WHERE kind = 'event'
  AND contract_id = 'CDLZF...'
GROUP BY topic
ORDER BY n DESC
LIMIT 20;
```

Ledger close health and transaction mix:

```sql
SELECT kind, count(*) AS records,
       min(ledger) AS first_ledger, max(ledger) AS last_ledger
FROM prism_records
GROUP BY kind;
```

Recent failed transactions:

```sql
SELECT id, ledger, tx_hash, json_extract(payload, '$.successful') AS ok
FROM prism_records
WHERE kind = 'transaction'
  AND successful = 0
ORDER BY ledger DESC
LIMIT 50;
```

## CGO-disabled builds

`go.mod` uses `modernc.org/sqlite`, which is pure Go. Verify the repository
still builds without CGO:

```sh
CGO_ENABLED=0 go build ./...
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build ./cmd/prism
```

The sink's tests run with `CGO_ENABLED=0` in CI.
