# Redis Streams sink

`stellar-prism` can publish stream records to a Redis Stream using pipelined
`XADD` commands over the built-in RESP/TCP+TLS client (`pkg/state`).

- [Quick start](#quick-start)
- [CLI flags](#cli-flags)
- [Idempotent stream IDs](#idempotent-stream-ids)
- [Stream trimming (`MAXLEN ~`)](#stream-trimming-maxlen-)
- [Consuming with `XREADGROUP`](#consuming-with-xreadgroup)
- [TLS and authentication](#tls-and-authentication)

---

## Quick start

```sh
prism events \
  --follow \
  --network mainnet \
  --contract CDLZF...CYSC \
  --sink-redis-url rediss://prism:secret@redis.internal:6379/0 \
  --sink-redis-stream prism:events \
  --sink-redis-maxlen 100000
```

---

## CLI flags

| Flag | Default | Description |
|---|---|---|
| `--sink-redis-url` | — | Redis URL (`redis://` or `rediss://`; supports `@/path/to/file` or `--sink-redis-url-file`) |
| `--sink-redis-stream` | — | Redis Stream key (required with `--sink-redis-url`) |
| `--sink-redis-maxlen` | `0` | Approximate stream cap via `XADD MAXLEN ~` (`0` disables trimming) |
| `--sink-redis-auto-id` | `false` | Use server-assigned `*` IDs instead of idempotent IDs derived from `Record.ID` |
| `--sink-redis-batch-size` | `100` | Records per pipelined `XADD` round trip |
| `--sink-redis-flush-interval` | `250ms` | Flush a partial batch after this interval (`0` disables the timer) |

---

## Idempotent stream IDs

By default (`--sink-redis-auto-id=false`), `prism` derives a deterministic,
monotonically ordered Redis Stream ID (`<ms>-<seq>`) from each record's
`Ledger` and `ID` (`sink.RedisStreamEntryID`):

- `<ms>` is the record's ledger sequence (`r.Ledger`).
- `<seq>` encodes the sub-ledger position parsed from `r.ID` (or an FNV-1a hash
  if `r.ID` is non-numeric).

If `prism` restarts and replays a record that was already appended, Redis
rejects the duplicate `XADD` because its ID is `<=` the stream's top item;
`RedisStreamSink` treats that response as an idempotent no-op. Pass
`--sink-redis-auto-id` to let Redis assign `*` IDs instead (for example when
merging multiple independent streams into one key).

---

## Stream trimming (`MAXLEN ~`)

When `--sink-redis-maxlen` is greater than `0`, every `XADD` includes
`MAXLEN ~ <n>`. Approximate trimming (`~`) lets Redis evict whole radix-tree
macro-nodes rather than scanning individual entries on every write, keeping
`XADD` $O(1)$ amortized while bounding stream memory.

---

## Consuming with `XREADGROUP`

Each stream entry stores the fields `id`, `kind`, `ledger`, `payload` (the
JSON record), and optional `contract_id` and `tx_hash`. Create a consumer group
and read with:

```sh
redis-cli XGROUP CREATE prism:events workers 0 MKSTREAM
redis-cli XREADGROUP GROUP workers worker-1 COUNT 10 BLOCK 5000 STREAMS prism:events >
```

---

## TLS and authentication

`--sink-redis-url` shares the same URL parser, ACL `AUTH <username> <password>`,
database `SELECT`, and `rediss://` TLS 1.2+ SNI handling as `--state-redis-url`.
