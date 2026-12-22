# Roadmap

An honest account of where this is going. Dates are intentions, not commitments.

Last reviewed: 2026-12-17. Review this document at every release so shipped work
moves out of "Near term" and known gaps stay linked to an open issue.

## Where things stand

Working and tested:

- `prism events` — contract, topic and type filters; one-shot or `--follow`
- `prism transactions` — `getTransactions` with SEP-35 cursor continuity,
  gap detection and classification; `--status`, `--trapped`, `--fee-bump`,
  `--fee-account` and `--memo` are views of the same stream
- `prism ledgers` — ledger close metadata
- `prism tx` — fetch and explain, through the lens explain path
- `prism abi` — resolve a contract's WASM via RPC and render its embedded spec
- Contract-spec-aware event decoding — `prism events --decode-spec` resolves
  each contract's ABI through RPC and `--spec` uses a local `.wasm`/`.json`
  spec, rendering declared struct and field names for every sink
  (`internal/cli/events.go`, `internal/cli/spec_decode.go`). Events without a
  usable spec fall back to the wire shape.
- `prism completion` and `prism gendocs` — shell completion and reference docs
- `--color auto|always|never` honoring `NO_COLOR`
- NDJSON on everything, flushed per record or per `--batch`
- Sinks: webhook, S3/GCS cloud storage, Prometheus, syslog/journald, Kafka
  (`pkg/sink/kafka.go`), NATS (`pkg/sink/nats.go`), ClickHouse
  (`pkg/sink/clickhouse.go`), Elasticsearch/OpenSearch
  (`pkg/sink/elasticsearch.go`), AMQP (`pkg/sink/amqp.go`), SQS/SNS
  (`pkg/sink/aws.go`), Google Pub/Sub (`pkg/sink/pubsub.go`), ZeroMQ
  (`pkg/sink/zeromq.go`), gRPC (`pkg/sink/grpc.go`), SSE and WebSocket
  (`pkg/sink/sse.go`, `pkg/sink/websocket.go`), TimescaleDB/PostgreSQL
  (`pkg/sink/timescale.go`), Parquet (`pkg/sink/parquet.go`), CSV
  (`pkg/sink/csv.go`), audit trail (`pkg/sink/audit_log.go`), dead letter
  queue (`pkg/sink/dlq.go`), composed with stdout through a fanout
- `--from` backfill, draining full pages at network speed, optionally with
  `--backfill-workers`
- `--since 10m` — relative windows converted to approximate start ledgers
- Reconnection with jittered backoff; retry never advances the cursor
- `--adaptive` — poll waits tuned from observed ledger close frequency
- Client-side `--topic-pattern` — glob, prefix and regex over decoded topics
- `--fanout-dir` — one NDJSON file per contract via the streaming demux
- Gap detection against the server's retention window: exit 2 by default, or
  `--gap-strategy resume` with the skipped range reported
- Optional cursor journal (`--state-file`) with background pruning, and
  `--resume` to continue a stream from the last recorded position
- `--stats` — a run summary on exit: records processed, duplicates dropped,
  retries and elapsed time
- `--heartbeat 30s` — a line on stderr after every idle interval during
  `--follow`, so a quiet contract is distinguishable from a hung process
  (`internal/cli/heartbeat.go`)
- Active-passive high availability with `--ha-lease-file`
  (`pkg/stream/ha.go`), plus health/readiness probes and Prometheus metrics
  (`pkg/stream/health.go`, `pkg/sink/prometheus.go`)
- OpenTelemetry traces and push metrics over OTLP/HTTP with
  `--otel-endpoint` / `--otel-metrics` (`pkg/stream/telemetry.go`,
  `pkg/sink/telemetry.go`, `internal/cli/telemetry.go`)
- Tamper-evident audit trail and verification (`pkg/sink/audit_log.go`,
  `internal/cli/audit.go`, `prism audit-verify`)
- Streaming core fully tested with no network, and mutation-checked
- An opt-in end-to-end suite that runs prism against a local Quickstart
  network (`make test-e2e`), including clean shutdown with no leaked goroutines
  (`internal/cli/e2e_test.go`), run nightly by
  `.github/workflows/e2e.yml`

Known limits, stated plainly:

- **No exactly-once across restarts for SQL sinks.** `--state-file` and
  `--resume` narrow the restart window to a single record, and TimescaleDB
  upserts on the primary key, but a process killed between emitting and
  recording still re-emits on restart. See Known gaps.
- **Polling, not push.** Soroban RPC has no subscription API, so latency is
  bounded by `--poll` (one ledger close by default).
- **~24-hour history.** RPC retention bounds how far `--from` can reach.
- **The library API is not frozen.** Expect breaking changes before v1.0.

## Known gaps

Each gap links to the open issue search for it so it can be tracked and closed
in one place.

- **Protocol 23+ compatibility completeness.** V4 event stages
  (`BeforeAllTxs`/`AfterTx`/`AfterAllTxs`) are flattened and not exposed on
  records, `TransactionResultMetaV1.PostTxApplyFeeProcessing` (LCM V2) is not
  read, and `--skip-unknown-meta` exists only on `prism storage`. The current
  behaviour is documented in
  [protocol_compatibility.md](reference/protocol_compatibility.md).
  Tracking: [open Protocol 23 issues](https://github.com/stellar-optics/stellar-prism/issues?q=is%3Aissue+is%3Aopen+protocol+23).
- **Alerting is not wired to the CLI.** `internal/cli/rule_engine.go` can
  evaluate alert rules and dispatch to `AlertSink` implementations, and
  Telegram/PagerDuty sinks exist in `pkg/sink/`, but no command flag constructs
  alert rules or registers those sinks.
  Tracking: [open alerting issues](https://github.com/stellar-optics/stellar-prism/issues?q=is%3Aissue+is%3Aopen+alerting).
- **Exactly-once for SQL sinks.** A transaction spanning the sink write and the
  cursor store is still missing, so a crash between the two can replay one
  record. `pkg/stream` defines a `TransactionalSink` interface for it, but no
  sink implements it yet (#434 was closed without that part; see #539).
  Tracking: [open exactly-once issues](https://github.com/stellar-optics/stellar-prism/issues?q=is%3Aissue+is%3Aopen+exactly-once).
- **No alert cooldown, grouping or rate limit.** The rule engine sends one
  alert per matching record per rule, so a busy contract can flood a
  Telegram or PagerDuty destination. #443 was closed as completed without this
  (see #539).
- **No cursor sharding across workers.** Several processes can share a locked
  state file, but there is no model for splitting a contract set between
  workers; #48 was closed as completed without one (see #539).
- **No client-side RPC rate limiter.** HTTP 429 is retried with backoff, but
  there is no token bucket and `Retry-After` is not read; `--max-rate`
  throttles emitted records, not RPC calls. #57 was closed as completed
  without this (see #539).
- **Shared state files deduplicate by key, not by filter.** Positions can be
  committed per ledger (`--checkpoint ledger`), and several processes can
  share one locked state file, but the file partitions streams by stream ID
  rather than recognising two IDs with identical filter sets as one stream.
  Tracking: [open cursor issues](https://github.com/stellar-optics/stellar-prism/issues?q=is%3Aissue+is%3Aopen+cursor+state-file).

## Near term

### Exactly-once delivery for transactional SQL sinks

Durable cursors landed as `--state-file` and `--resume`, and `--rewind` is the
manual escape hatch to step a run back and reprocess recent records. True
exactly-once still needs a transaction spanning the sink and the cursor store,
which a CLI writing to stdout cannot have. TimescaleDB/PostgreSQL is the
realistic first target because its `COPY` + `ON CONFLICT` path already runs in
one transaction.

### Wire alerting rules into the CLI

The rule engine and the notification sinks exist as library pieces, with unit
tests in `internal/cli/rule_engine_test.go` and `pkg/sink/telegram_test.go` /
`pkg/sink/pagerduty_test.go`. What is missing is a CLI surface to load rules,
select Telegram/PagerDuty/webhook destinations, and tie them to the event
stream.

### Protocol 23+ metadata completeness

Keep [protocol_compatibility.md](reference/protocol_compatibility.md) current
as the SDK gains newer XDR arms. Remaining work: expose V4 event stages rather
than flattening them, read LCM V2 post-transaction fee processing in
`fee-stats`, and extend `--skip-unknown-meta` beyond `prism storage`.

## Later, and less certain

### Horizon as a second backend

Horizon offers SSE streaming for classic operations, which would genuinely be
push rather than polling. It is a different API shape and a different data
model, so it would be a second `Source` family rather than a drop-in.

## Explicitly not planned

- **Indexing.** prism can write records to PostgreSQL/TimescaleDB or Parquet,
  but it does not index, query or serve them. Mercury and Zephyr remain the
  hosted indexers; prism's sinks are for the store you already run.
- **Transaction submission or signing.** prism reads. It never handles secret
  keys, and adding that would make an inspection tool security-sensitive.
- **Reimplementing XDR decoding.** That is
  [stellar-xdr-lens](https://github.com/stellar-optics/stellar-xdr-lens)'s job,
  and duplicating it would let the two tools disagree about what a value means.
- **Reorg handling.** Stellar ledgers are final on close. Code for a hazard
  that cannot occur is code that cannot be tested.
- **Competing with `stellar events` on one-shot queries.** Where the official
  CLI does the job better, prism should point at it.

## Contributing to the roadmap

Adding a source or a sink is designed to be a one-file change — see
[architecture.md](architecture.md). If you want something here sooner, open an
issue describing what you were trying to debug and where prism fell short;
concrete cases are far more useful than feature requests.
