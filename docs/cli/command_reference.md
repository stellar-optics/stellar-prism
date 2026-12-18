# prism command reference

Every `prism` command, its arguments and flags, with defaults and example
invocations. Configuration files and environment variables are covered in
[config_options.md](config_options.md).

The flag tables on this page are generated from the CLI's own `--help`
output, so names, types and defaults match the binary. When you add or change
a flag, update this page in the same pull request; `prism <command> --help` is
always the final word.

- [Conventions](#conventions)
- [Global flags](#global-flags)
- [Shared streaming flags](#shared-streaming-flags)
- Streaming commands:
  [`events`](#prism-events) ·
  [`serve`](#prism-serve) ·
  [`transactions`](#prism-transactions) ·
  [`ledgers`](#prism-ledgers) ·
  [`operations`](#prism-operations) ·
  [`storage`](#prism-storage) ·
  [`contracts`](#prism-contracts) ·
  [`wasm`](#prism-wasm) ·
  [`trades`](#prism-trades) ·
  [`fee-stats`](#prism-fee-stats) ·
  [`simulate`](#prism-simulate) ·
  [`aggregate`](#prism-aggregate)
- One-shot and offline commands:
  [`tx`](#prism-tx) ·
  [`diff`](#prism-diff) ·
  [`abi`](#prism-abi) ·
  [`generate-types`](#prism-generate-types) ·
  [`health`](#prism-health) ·
  [`audit`](#prism-audit) ·
  [`audit-verify`](#prism-audit-verify) ·
  [`rewind`](#prism-rewind) ·
  [`completion`](#prism-completion) ·
  [`version`](#prism-version)
- [Configuration (`config`)](#configuration-config)
- [Exit codes](#exit-codes)
- [Known help-text discrepancies](#known-help-text-discrepancies)

## Conventions

```text
prism [global flags] <command> [arguments] [flags]
```

- **Flag order does not matter.** Global flags may appear before or after the
  command name.
- **Types.** `duration` takes Go durations (`500ms`, `30s`, `5m`, `1h30m`).
  `stringArray` flags are repeatable and keep each value whole, commas
  included (`--topic 'AAAAAQ==,*'`). `strings` flags are repeatable *and*
  split on commas (`--type contract,system` equals
  `--type contract --type system`). Booleans are set by naming them
  (`--follow`) or explicitly (`--follow=false`).
- **Defaults.** A dash (—) in the *Default* column means the zero value:
  empty, `0` or `false`, which for most flags means "off".
- **Every flag can be configured.** Any flag in this document can also be
  set with a `PRISM_<FLAG_NAME>` environment variable or a key in a config
  file. A flag on the command line always wins. See
  [config_options.md](config_options.md).
- **stdout is data, stderr is diagnostics.** Records go to stdout (or a
  sink); retries, gap notices, heartbeats and summaries go to stderr, so a
  piped NDJSON stream is never contaminated.

## Shared streaming flags

The streaming commands — `events`, `serve`, `transactions`, `ledgers`,
`operations`, `storage`, `contracts`, `wasm`, `trades`, `fee-stats`,
`simulate` and `aggregate` — share the flags below. The generated command
sections after this overview list every flag registered on each command,
including these shared flags and any default `--page-size`.

### Position, polling and lifecycle

| Flag | Type | Default | Description |
|---|---|---|---|
| `--follow`, `-f` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--limit`, `-n` | int | — | stop after this many records (0 means unlimited) |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |

- Without `--follow`, a command drains what the server currently has and
  exits; with it, the command keeps polling as ledgers close.
- `--from` and `--since` are mutually exclusive. Neither can reach further
  back than the RPC's retention window.
- `--rewind 500` steps back 500 ledgers from the start point; `--rewind 30m`
  steps back roughly 30 minutes' worth. While following, sending `SIGUSR2`
  steps back again by the same distance.

```console
prism events --contract CDLZF... --since 10m --follow
prism transactions --from 1234567 --limit 100000 --backfill-workers 4 --json > txs.ndjson
prism events --contract CDLZF... --rewind 500 --follow
```

### RPC retries and gaps

| Flag | Type | Default | Description |
|---|---|---|---|
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--gap-strategy` | string | `"fail"` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |

A failed RPC call is retried with the cursor unchanged, waiting
`--retry-backoff`, then doubling up to `--retry-backoff-max`, with jitter.
Only transient failures (connection errors, timeouts, HTTP 429/502/503/504)
are retried. A gap — records pruned before prism read them — exits with
status 2 under the default `--gap-strategy fail`. See
[the troubleshooting guide](../troubleshooting/streaming_gaps_and_lag.md).

### Output format and destination

| Flag | Type | Default | Description |
|---|---|---|---|
| `--json` | bool | — | emit NDJSON, one record per line |
| `--format` | string | `is human-readable; --json remains supported` | output format: csv or tsv |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--rotate-size` | int | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | show live ledger timing and ingest statistics on stderr (with --follow and a terminal stdout) |
| `--dry-run` | bool | — | global preflight: validate filters, RPC and sink access, print a readiness checklist and exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks |

```console
# NDJSON into jq
prism events --contract CDLZF... --follow --json | jq -r '.contract'

# CSV with chosen columns
prism events --contract CDLZF... --format csv --csv-fields ledger,tx_hash,topics

# Append to a file, rotating at 100 MiB and keeping 10 gzipped files
prism ledgers --follow --json --output-file /var/log/prism/ledgers.ndjson \
  --rotate-size 104857600 --rotate-keep 10 --rotate-compress
```

### Durable cursors and state

| Flag | Type | Default | Description |
|---|---|---|---|
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--checkpoint-interval` | duration | `5s` | flush and checkpoint emitted progress at least this often when no page boundary arrives |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--stream-id` | string | hash of the command, network, arguments and filters | name this stream's partition in --state-file, so several prism processes can share one file |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. `7d` or `36h`; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-region` | string | `us-east-1, else $AWS_REGION` | region of the AWS key |
| `--state-kms-token-env` | string | `"GOOGLE_OAUTH_ACCESS_TOKEN"` | environment variable holding the OAuth token used to reach the GCP key service |
| `--pg-dsn` | string | `$PRISM_PG_DSN; empty disables persistence` | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (also `@/path/to/file` or `--pg-dsn-file`) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: &lt;command&gt;/&lt;hash of --from and filters, so each distinct stream resumes itself) |

`--state-file` writes one of two formats:

- **Cursor journal**: used when the path ends in `.jsonl`, or with
  `--resume`, `--prune-max-age`, state encryption or `--ha-lease-file`. It
  holds one checkpoint per delivered page, is compacted by the background
  pruner, and is resumed with `--resume`. An explicit `--from` or `--since`
  wins over the recorded cursor.
- **Position file**: any other `--state-file`. It holds each stream's
  latest position plus a bounded checkpoint history, and is resumed
  automatically on the next run. Here the saved position wins: `--from` is
  ignored, with a notice. This is the format [`prism rewind`](#prism-rewind)
  edits.

#### Sharing one state file between processes

A position file is partitioned by **stream ID** (schema version 2): one entry
per stream, keyed by `--stream-id`. When `--stream-id` is omitted, prism
derives a stable ID such as `events/3fa2c1d09b7e4a55` from the command, the
network, the positional arguments and every filter flag. Operational flags —
output format, sinks, `--from`, `--limit`, `--follow`, the state flags
themselves — are left out, so a run restarted with a different `--limit` or
output file still finds its own cursor.

Several prism processes can therefore point at the same file:

```console
prism events --contract CAMM... --follow --state-file /var/lib/prism/state.json --stream-id events_amm
prism transactions --follow        --state-file /var/lib/prism/state.json --stream-id tx_main
```

Every save is a locked read-modify-write: prism takes an exclusive lock on
`<state-file>.lock`, re-reads the file, replaces only its own partition, and
atomically renames a fresh copy into place. A stream can never overwrite
another stream's cursor, even when both save at the same instant. A version 1
file written by an older prism is adopted by the first stream that opens it
and upgraded on its next save. If that stream is a different kind (a different
`source`), the old position is kept under the `default` stream ID.

Each stream's entry carries a `history` of checkpoints, at most one an hour.
History older than `--prune-after` is pruned during saves (at most every six
hours) and by a background compactor every six hours, so the file stays small
under months of continuous operation. Pruning never touches the resume cursor
and always keeps the newest checkpoint.

```console
# Journal: record the position as the stream runs, then continue from it
prism events --contract CDLZF... --follow --state-file ~/.cache/prism/events.jsonl
prism events --contract CDLZF... --follow --state-file ~/.cache/prism/events.jsonl --resume

# Resume from PostgreSQL instead of a file
PRISM_PG_DSN=postgres://prism@db/prism prism transactions --follow
```

### High availability, health and metrics

| Flag | Type | Default | Description |
|---|---|---|---|
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on 127.0.0.1:PORT (0 disables the health server) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on 127.0.0.1:PORT (0 disables; --metrics-addr takes precedence) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 or 0.0.0.0:9090 |

The lease is a kernel file lock: `flock` on Linux, macOS and the BSDs,
`fcntl` record locks on Solaris, illumos and AIX, and `LockFileEx` on Windows.
The kernel releases the lock the moment the leader process exits, crash and
`kill -9` included. A standby polls for the lock without blocking every
`--ha-standby-poll`, so it takes over and resumes from the last committed
cursor within one poll, well under a second by default. A leader that is
alive but partitioned is fenced by the lease record's epoch once `--ha-ttl`
lapses. To fail over between hosts, put the lease file on a shared file system
that supports these locks.

`--health-port` serves `/healthz`, `/readyz` and a `/metrics` endpoint with
`prism_stream_lag` (ledgers behind the server) and related gauges.
`--metrics-addr` serves the sink-side Prometheus metrics, including the
`prism_ledger_latency_seconds` histogram. Together with `--pprof-port` and
`--metrics-port`, `--health-port` binds `127.0.0.1` by default; Kubernetes
users scraping over the pod IP must use `--metrics-addr 0.0.0.0:9090`.

### Dead-letter queue

| Flag | Type | Default | Description |
|---|---|---|---|
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |

### Additional sinks

Each sink is off unless its flags are set. Several may be combined; every
record is delivered to the normal output and to each configured sink, and a
sink failure stops the stream rather than dropping records.

**Kafka and AMQP**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--kafka-brokers` | strings | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kafka-partition-by` | string | `"contract"` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--amqp-url` | string | `$PRISM_AMQP_URL` | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (also `@/path/to/file` or `--amqp-url-file`) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |

**Webhook**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for `--webhook-batch-timeout` |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | `$PRISM_WEBHOOK_SECRET` | HMAC-SHA256 secret for X-Prism-Signature (also `@/path/to/file` or `--webhook-secret-file`) |

**Object storage (S3 / GCS)**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--cloud-provider` | string | `"s3"` | object store provider: "s3" or "gcs" |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-prefix` | string | `"prism"` | key prefix for archived objects |
| `--cloud-url` | string | `GCS: https://storage.googleapis.com` | object store endpoint for archival uploads |
| `--cloud-region` | string | `us-east-1` | S3 signing region |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |

**Elasticsearch / OpenSearch**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-index` | string | `"stellar-events"` | base Elasticsearch index; records roll over daily |
| `--sink-es-api-key` | string | `$PRISM_SINK_ES_API_KEY`, else `$PRISM_ES_API_KEY` | Elasticsearch API key (also `@/path/to/file` or `--sink-es-api-key-file`) |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-es-password` | string | `$PRISM_SINK_ES_PASSWORD` | Elasticsearch basic-auth password (also `@/path/to/file` or `--sink-es-password-file`; prefer an API key) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |

**NATS, ZeroMQ and cloud messaging**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--sink-nats` | string | `$PRISM_SINK_NATS` | NATS server URL (also `@/path/to/file` or `--sink-nats-file`) |
| `--nats-subject` | string | `"stellar.events.{{.ContractID}}"` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--sink-zmq` | string | — | ZeroMQ PUB endpoint |
| `--zmq-topic` | string | `"stellar.events.{{.ContractID}}"` | ZeroMQ topic template using .ContractID, .Topic0, .ID or .Ledger |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--pubsub-ordering` | string | `"contract"` | Pub/Sub message ordering key mode: `"contract"` (order event records by contract ID; leave non-event records unordered) or `"none"` (disable ordering keys) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |

**Files: Parquet, syslog and audit trail**

| Flag | Type | Default | Description |
|---|---|---|---|
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-format` | string | `"rfc5424"` | syslog message format: "rfc5424" or "journald" |
| `--syslog-facility` | string | `"local0"` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-app` | string | `"prism"` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | `<audit file>.key, created if absent` | Ed25519 private key signing the audit checkpoints |

```console
# Publish to Kafka, keyed by contract so each contract stays ordered
prism events --contract CDLZF... --follow \
  --kafka-brokers kafka-1:9092,kafka-2:9092 --kafka-topic soroban-events

# Signed webhook batches (secret stays in a file or environment)
PRISM_WEBHOOK_SECRET_FILE=/run/secrets/webhook prism events --contract CDLZF... --follow \
  --webhook-url https://hooks.example.com/prism --webhook-batch-size 50

# Archive to S3 in gzipped NDJSON chunks
prism transactions --follow --cloud-provider s3 --cloud-bucket my-archive \
  --cloud-prefix prism/txs --cloud-region eu-west-1

# A tamper-evident audit trail, verified later with prism audit-verify
prism events --contract CDLZF... --follow --sink-audit /var/log/prism/audit.log
```

<!-- BEGIN GENERATED COMMANDS -->
## Global flags

Accepted by every command.

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

## Commands

### prism abi

Fetch a contract's WASM bytecode through getLedgerEntries, parse the
Soroban spec embedded in its contractspecv0 custom section, and render
functions, types and events with human-readable argument names.

The lookup is two RPC calls: the contract instance names the WASM hash, and
the code entry carries the bytecode. No other network access is made. --spec
replaces the lookup with a local WASM or contract spec JSON file; otherwise
specs are cached in memory and on disk under --spec-cache-dir with a
configurable TTL to avoid redundant RPC requests.

With --function, only that function is shown. Repeating --arg decodes actual
base64 ScVal arguments against the function's parameter names and types, so
an event or invocation can be read without translating the wire shape by
hand.

```text
prism abi <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--arg` | stringArray | — | base64 ScVal argument to decode; repeatable and requires --function |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--function` | string | — | show only this function and decode any --arg values against it |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--spec` | string | — | read the contract spec from a local .wasm or .json file instead of RPC |
| `--spec-cache-dir` | string | `~/.cache/prism/specs` | directory to cache parsed contract specs on disk (empty disables disk cache) |
| `--spec-cache-ttl` | duration | `24h0m0s` | TTL for cached contract specs (default: 24h) |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
# List everything the contract exposes
  prism abi CBGSB...

  # Show one function and decode its arguments
  prism abi CBGSB... --function transfer \
    --arg AAAAAwAAAAc= --arg AAAAAwAAAAo=

  # Read a local build artifact without touching RPC
  prism abi CBGSB... --spec ./target/wasm32-unknown-unknown/release/c.wasm
```

#### prism abi encode

Encode --arg name=value pairs against a function's spec types and print
base64 ScVals ready to paste into stellar contract invoke or a test harness.
Arguments may be given in any order, but every input needs exactly one value.
--spec reads the contract spec from a local .wasm or .json file.

```text
prism abi encode <contract-id> <function> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--arg` | stringArray | — | argument as name=value; repeatable and checked against the function spec |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--spec` | string | — | read the contract spec from a local .wasm or .json file instead of RPC |
| `--spec-cache-dir` | string | `~/.cache/prism/specs` | directory to cache parsed contract specs on disk (empty disables disk cache) |
| `--spec-cache-ttl` | duration | `24h0m0s` | TTL for cached contract specs (default: 24h) |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--contract` | strings | — | contract ID to watch; repeatable, up to 5 |
| `--contracts-file` | string | — | read and hot-reload contract IDs from this file (one per line) |
| `--dedup-window` | int | `10000` | drop re-polled duplicate events, remembering this many recent fingerprints (0 disables) |
| `--exclude-contract` | strings | — | contract ID to exclude; repeatable |
| `--exclude-topic` | stringArray | — | topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable |
| `--fanout-dir` | string | — | write each watched contract's events to its own NDJSON file in this directory, in addition to the main output |
| `--filter-expr` | string | — | client-side boolean expression evaluated against decoded event payloads |
| `--max-rate` | float | — | maximum events per second to emit (0 disables) |
| `--max-restarts` | int | — | maximum stream restarts after panics (0 means unlimited) |
| `--serve-auth-token` | string | — | require `Authorization: Bearer <token>` on SSE, WebSocket and gRPC (env `PRISM_SERVE_AUTH_TOKEN`; 401 / `Unauthenticated` when missing or wrong) |
| `--tls-cert` / `--tls-key` | string | — | TLS certificate and key for HTTPS/WSS and gRPC |
| `--tls-client-ca` | string | — | require and verify client certificates signed by this CA (PEM); enables mTLS |
| `--sample-rate` | float | — | fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--topic-pattern` | stringArray | — | client-side topic pattern as comma-separated segments over decoded topics: "*", "**", "prefix:TEXT", "re:REGEX", or plain text with "*" and "?" globs; repeatable, up to 5 |
| `--topic-regex` | stringArray | — | client-side topic rule as segment-index:regexp; repeatable and all rules must match |
| `--type` | strings | — | event type to include: contract, system or diagnostic (default: all) |

```console
prism abi encode CBGSB... set_count --arg count=7
  prism abi encode CBGSB... transfer --arg to=CBGSB... --arg amount=1000
```

#### prism abi inspect

Resolve a contract's on-chain spec and print its complete interface.

The markdown view is deliberately plain text with no colour codes, so it can
be pasted into an issue or a document as-is. Function and argument docstrings
are shown next to parameter types and return types.

With --json the same information is emitted as a stable object for editors and
other tooling.

```text
prism abi inspect <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit the ABI inspection as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
# Human-readable markdown
  prism abi inspect CBGSB...

  # Structured output for tooling
  prism abi inspect CBGSB... --json | jq '.functions[].name'
```

### prism aggregate

Aggregate Soroban contract events into time-windowed metrics.

Supported window durations: 10s, 30s, 1m, 5m, 15m, 1h (e.g., --window 1m)

Supported metrics:
  count                    - number of events in window
  sum:<field>              - sum of numeric field (e.g., sum:value.amount)
  avg:<field>              - average of numeric field
  min:<field>              - minimum of numeric field
  max:<field>              - maximum of numeric field
  unique_count:<field>     - count of unique values for field (e.g., unique_count:topics[0].symbol)

Multiple --metric flags can be specified. Each window emits one aggregate record per contract.

```text
prism aggregate [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metric` | stringArray | — | metric to compute: count, sum:<field>, avg:<field>, min:<field>, max:<field>, unique_count:<field>; repeatable |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | string | — | time window for aggregation (e.g., 10s, 1m, 5m, 1h) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Count events per contract per minute
  prism aggregate --contract CBGSB... --window 1m --metric count

  # Sum and avg of transfer amounts over 5-minute windows
  prism aggregate --contract CBGSB... --window 5m --metric "sum:value.amount" --metric "avg:value.amount"

  # Unique senders per contract per hour
  prism aggregate --contract CBGSB... --window 1h --metric "unique_count:value.from"
```

### prism audit

Validate the integrity of an NDJSON stream dump.

Checks that:
- No ledger sequences were skipped
- Event IDs are strictly increasing
- No duplicate event IDs exist
- Timestamps are monotonically non-decreasing

Examples:

  # Validate NDJSON from stdin
  cat events.ndjson | prism audit

  # Validate a specific file
  prism audit /data/events/2026-10-20.ndjson

  # Skip a header line before validating
  tail -n +2 events.ndjson | prism audit

```text
prism audit [file|--] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--file` | string | — | path to NDJSON file to audit (defaults to stdin) |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

### prism audit-verify

Verify the integrity of an audit trail written with --sink-audit.

Every audited record is hashed together with the hash of the record before
it, so a change to any record changes every hash after it. The checkpoints
written along the way are signed, which is what catches a trail that was
edited and re-hashed from the beginning.

Checks that:
- Every record still hashes to the value that was written with it
- Every record links to the record before it, so nothing was deleted
- Every signed checkpoint matches the chain it covers and still verifies
- The trail is signed with the expected key, when one is given

Examples:

  # Verify an audit trail
  prism audit-verify /var/log/prism/audit.log

  # Verify a trail against a known public key
  prism audit-verify --public-key /etc/prism/audit.pub /var/log/prism/audit.log

  # Print the key a trail is signed with, so it can be pinned elsewhere
  prism audit-verify --print-public-key /var/log/prism/audit.log

  # Verify a trail from stdin
  cat audit.log | prism audit-verify

```text
prism audit-verify [file|--] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--file` | string | — | path to the audit trail to verify (defaults to stdin) |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--print-public-key` | bool | — | print the PEM public key the trail is signed with |
| `--public-key` | string | — | path to a PEM public key the trail must be signed with |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

### prism benchmark

Generate records at a fixed rate, or as fast as the sinks accept them, and
report throughput, latency and memory allocation for the configured sinks.

A rate of zero runs at maximum speed. Every sink flag the streaming commands
accept works here too, so the same flags that configure ingestion in production
configure the benchmark: a webhook, Elasticsearch, NATS, S3 or GCS archive,
Parquet or SQS/SNS/PubSub destination is measured exactly as it would be
written to.

Use --source replay:DIR to replay captured records instead of generating them.
The directory is walked for .json, .ndjson and .jsonl files; a JSON file may
hold one record or an array of records, an NDJSON file one record per line. The
fixtures repeat until the duration elapses. Files are ordered by path, so a
replay is reproducible.

--cpu-profile and --mem-profile record a pprof profile of the measured run, which
is how a deployment's CPU and memory limits are sized against real throughput.

```text
prism benchmark [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--cpu-profile` | string | — | write a pprof CPU profile covering the measured run to this file |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--duration` | duration | `30s` | run the benchmark for this long |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--mem-profile` | string | — | write a pprof heap profile at the end of the run to this file |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rate` | int | — | records per second to generate (0 runs at maximum speed) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--source` | string | `synthetic` | load source: "synthetic" or "replay:DIR" to replay captured fixture records |
| `--sse` | string | — | alias for --serve-sse |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Measure encoding throughput against the in-process sink
  prism benchmark --duration 30s

  # Drive a webhook at 5,000 records per second for one minute
  prism benchmark --rate 5000 --duration 1m --webhook-url https://worker.example/events

  # Replay captured ledger batches into a local Elasticsearch
  prism benchmark --source replay:./testdata/ledgers --duration 5m --sink-es-url http://localhost:9200
```

### prism completion

Generate an autocompletion script for prism.

The script includes static command and flag completion, plus suggestions for
enumerated flag values such as --color, --type and --gap-strategy. Source the
output in your shell's startup file, for example:

  prism completion bash > /etc/bash_completion.d/prism
  prism completion zsh  > "${fpath[1]}/_prism"
  prism completion fish > ~/.config/fish/completions/prism.fish

```text
prism completion [bash|zsh|fish|powershell]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
# Bash, loaded for the current session
  source <(prism completion bash)

  # Zsh
  prism completion zsh > "${fpath[1]}/_prism"

  # Fish
  prism completion fish > ~/.config/fish/completions/prism.fish

  # PowerShell
  prism completion powershell | Out-String | Invoke-Expression
```

### prism contracts

Watch contract storage changes, restoration and deployment activity, including TTL live-until ledgers and low-TTL warnings. TTL entries expose their ledger key hash, since RPC does not associate them with contract IDs in transaction metadata.

```text
prism contracts [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--network-passphrase` | string | `Test SDF Network ; September 2015` | network passphrase for contract ID derivation |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--watch` | stringSlice | — | contract ID to watch; repeatable |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism contracts --watch CDLZF... --follow
  prism contracts --follow --watch CDLZF... --json
```

### prism diff

Diff two transactions fetched from RPC, or follow path-level changes to
one contract's storage as new ledger updates arrive.

Transaction mode compares envelopes, results, and transaction metadata using
stellar-xdr-lens. Contract mode uses transaction ledger metadata to compare
successive contract data entries.

--envelope-only  Compare only the transaction envelopes (XDR).
--meta-only      Compare only the transaction metadata (results).

Example:

  # Diff two transactions
  prism diff TXHASH1 TXHASH2

  # Diff envelopes only
  prism diff TXHASH1 TXHASH2 --envelope-only

  # Diff metadata only
  prism diff TXHASH1 TXHASH2 --meta-only

  # Follow path-level changes to contract storage
  prism diff --contract CDLZ... --follow

```text
prism diff [<txHash1> <txHash2>] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | string | — | follow structural storage diffs for this contract |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--envelope-only` | bool | — | Compare only the transaction envelopes |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--meta-only` | bool | — | Compare only the transaction metadata |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

### prism doctor

doctor runs diagnostic health checks against Soroban RPC nodes, configured sinks,
state directories, and system file descriptor limits to verify operational readiness.

It exits 0 if all required checks pass, or 1 if any critical checks fail.

```text
prism doctor [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--cloud-bucket` | string | — | S3 or GCS cloud storage bucket to test |
| `--cloud-url` | string | — | custom cloud storage endpoint URL |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (host:port) to test connectivity |
| `--kafka-topic` | string | — | Kafka topic for sink connectivity |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pg-dsn` | string | — | alias for --timescale-dsn (also @/path/to/file or --pg-dsn-file) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint to test connectivity |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | `.prism.state` | state directory or file path to check permissions and locking |
| `--timescale-dsn` | string | — | PostgreSQL/TimescaleDB connection string to test connectivity (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file) |
| `--timescale-dsn-file` | string | — | read the value of --timescale-dsn from this file (keeps the secret off the command line) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
# Test default or environment configuration
  prism doctor

  # Test against a specific RPC URL and testnet
  prism doctor --rpc-url https://soroban-testnet.stellar.org --network testnet

  # Test specific config file and sinks
  prism doctor --config /path/to/.prism.yaml
  prism doctor --timescale-dsn "$DATABASE_URL" --state-file .prism.state
```

### prism events

Stream Soroban contract events, decoded as they arrive.

Without --follow this drains what the server already has and exits, which is
useful in a pipeline. With --follow it keeps going, reconnecting through
dropped connections without losing or repeating events.

Topic filters are evaluated by the server and use its wildcard syntax: "*"
matches exactly one segment, and "**" matches zero or more and must come
last. The semantics are identical to `stellar events --topic`.

Use --filter-expr for client-side predicates over decoded values and topics,
or --topic-regex for regular expressions over decoded topic symbols and
strings. --watchlist reads contract IDs from a file and reloads it whenever it
changes, so contracts can be added or removed without restarting a --follow
stream; addresses beyond the RPC limit of five are queried in coordinated
groups.

Events are retained by RPC for roughly 24 hours, so --from cannot reach
further back than that. If the stream ever falls behind that window, prism
reports the missed ledger range and exits 2 rather than skipping silently.

With --pg-dsn the position is committed to PostgreSQL after every record, so
an interrupted run resumes where it stopped instead of starting over.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism events [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--aggregate` | bool | — | print rolling throughput (event count, events/sec, unique senders) over a sliding --window instead of each event |
| `--aggregate-interval` | duration | `10s` | how often --aggregate prints a window summary |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--contracts-file` | string | — | alias for --watchlist |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--decode-spec` | bool | — | resolve each contract's ABI through RPC and render events with their declared field names (falls back to the wire shape when no spec is published) |
| `--dedup-window` | int | `10000` | drop re-polled duplicate events, remembering this many recent fingerprints (default 10000; 0 disables) |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--exclude-contract` | stringSlice | — | contract ID to exclude; repeatable |
| `--exclude-topic` | stringArray | — | topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable |
| `--fanout-dir` | string | — | write each watched contract's events to its own NDJSON file in this directory, in addition to the main output |
| `--filter-expr` | string | — | client-side boolean expression evaluated against decoded event payloads |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-rate` | float64 | — | maximum events per second to emit (0 disables) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--sample-rate` | float64 | — | fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--spec` | string | — | decode matching events with a local contract spec (.wasm or .json) instead of an RPC lookup |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--topic-pattern` | stringArray | — | client-side topic pattern over decoded topics: exact text, "transfer*", "[transfer, *]", "*", "**", "prefix:TEXT", "re:REGEX", or "*" and "?" globs; repeatable |
| `--topic-regex` | stringArray | — | client-side topic rule as segment-index:regexp; repeatable and all rules must match |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--watchlist` | string | — | read contract IDs from this file (one per line, # comments allowed) and hot-reload it while streaming; lifts the 5-contract limit |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | duration | `1m0s` | sliding window length for --aggregate (e.g. 30s, 1m, 5m) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow one contract
  prism events --contract CBGSB... --follow

  # Filter by topic, taking the last 20 and exiting
  prism events --contract CBGSB... --topic 'AAAAAQ==,*' --limit 20

  # NDJSON into jq
  prism events --contract CBGSB... --follow --json | jq -r '.contract'

  # Filter decoded payload values locally
  prism events --filter-expr 'value.amount > 1000000000 && topics[0].symbol == "transfer"'

  # Match related topic names and hot-reload a larger contract set
  prism events --watchlist /etc/prism/watchlist.txt --topic-regex '0:^transfer.*,1:.*' --follow

  # Backfill from a ledger then keep following
  prism events --from 1234567 --follow

  # Rolling throughput over the last minute, printed every 10s
  prism events --watchlist ./watchlist.txt --follow --aggregate --window 1m

  # Resume across restarts with a durable cursor in PostgreSQL
  prism events --contract CBGSB... --follow --pg-dsn "$PRISM_PG_DSN"

  # Durable cursor: resume where the previous run stopped
  prism events --contract CBGSB... --follow --state-file ./prism.state.json

  # Reprocess the last 500 ledgers, then keep following
  prism events --contract CBGSB... --rewind 500 --follow
```

### prism fee-stats

Stream fee-market telemetry for each ledger close: base fee, base reserve,
fee pool, circulating coins, rolling fee averages, capacity usage and surge
pricing status, plus per-operation inclusion fee distributions (min, mode,
p10, p50, p90, p95, p99, max) for both the fee charged and the fee bid.

The table output shows min/mode/p10/p50/p95 of the inclusion fee charged;
--json emits the full distributions under inclusionFeeCharged and
inclusionFeeBid for automated bidders.

```text
prism fee-stats [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `50` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism fee-stats --follow
  prism fee-stats --follow --json
  prism fee-stats --from 1234567 --json
```

### prism gendocs

Generate reference documentation for every prism command.

"markdown" writes one .md file per command into --dir, suitable for a static
site, and updates command_reference.md between its generated markers. "man"
writes one roff man page per command, suitable for installation under
/usr/share/man/man1.

```text
prism gendocs [man|markdown]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dir` | string | `docs` | directory to write generated documentation into |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
prism gendocs markdown --dir docs/reference
  prism gendocs man --dir docs/man
```

### prism generate-types

Fetch a contract's WASM bytecode from RPC and generate idiomatic Go
structs and unpacking functions for every event type defined in its ABI.

The contract's custom WASM section contains ScSpecEntry entries that describe
each event's topics and values. This command parses those specifications and
emit Go code that eliminates the need for manual type-assertion boilerplate
when consuming prism streams.

Example:

  # Generate types for a contract
  prism generate-types --contract CDLZF3MA... --out ./events_gen.go

  # Generate types and write to a specific path
  prism generate-types --contract CDLZF3MA... --out ./pkg/events/events_gen.go

```text
prism generate-types --contract CDLZF... --out ./events_gen.go [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | string | — | contract ID to generate types for (required) |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--out` | string | — | output file path (required) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

### prism health

Probe a Soroban RPC endpoint with getHealth and report its ledger latency.

One probe runs by default, so the command is safe in a cron job or a CI gate:
it exits 1 when the endpoint is not healthy or its latest ledger is older than
--max-ledger-age.

With --follow it checks every --interval until interrupted. A healthy result
resets the consecutive-failure count; --fail-after N makes the command exit 1
after N unhealthy checks in a row, while the default of 0 keeps watching.

The probe is a single getHealth call. No other endpoint is contacted, and the
command makes no RPC calls at all when validation fails.

```text
prism health [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--fail-after` | int | — | with --follow, exit after this many consecutive unhealthy checks (0 keeps watching) |
| `--follow` | bool | — | keep checking on an interval instead of exiting after one probe |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-timeout` | duration | `5s` | timeout for a single getHealth request |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--interval` | duration | `30s` | how long to wait between checks with --follow |
| `--json` | bool | — | emit one JSON object per check, one per line |
| `--max-ledger-age` | duration | `1m0s` | treat the endpoint as unhealthy when its latest ledger is older than this |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
# One probe, human-readable output
  prism health

  # A CI gate against testnet
  prism health --json

  # Watch a load-balanced endpoint, failing after three bad probes
  prism health --rpc-url $RPC_A --rpc-url $RPC_B \
    --follow --interval 10s --fail-after 3
```

### prism ledgers

Stream ledger close metadata as ledgers close.

Ledger metadata is large, so --compact is often what you want when watching
for liveness rather than reading contents.

With --pg-dsn the position is committed to PostgreSQL as the stream advances,
so an interrupted run resumes where it stopped.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism ledgers [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--consensus` | bool | — | extract signed consensus value and close delta diagnostics (headers do not prove quorum health) |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--expected-validator` | stringSlice | — | expected value signer address; repeatable, requires --consensus |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `50` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism ledgers --follow --compact
  prism ledgers --from 1234567 --limit 5 --json
```

### prism operations

Deconstruct transactions into deterministic operation records.

Use --type and --source-account to narrow the stream, and --follow to keep
watching new ledgers.

```text
prism operations [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--source-account` | stringSlice | — | operation source account to include; repeatable |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | operation type to include, such as payment or invoke_host_function |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism operations --type payment --type invoke_host_function --follow
  prism operations --source-account G... --json
```

### prism replay

Download and parse historical ledger close metadata directly from Stellar
history archive buckets (GZ/XDR files) offline, without contacting live RPC nodes.

Historical records can be streamed to stdout or fanned out into any configured sink
(Parquet, ClickHouse, PostgreSQL, Kafka, etc.).

```text
prism replay --archive-url <url> --start-ledger <N> --end-ledger <M> [sink_flags] [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--archive-url` | string | — | base URL or filesystem path of Stellar history archive |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--concurrency` | int | `4` | concurrent download workers |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--end-ledger` | uint32 | — | end ledger sequence (inclusive) |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--start-ledger` | uint32 | — | start ledger sequence (inclusive) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Replay a range of ledgers to stdout as JSON
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 1000 --end-ledger 2000 --json

  # Replay into partitioned Parquet files offline
  prism replay --archive-url file:///data/stellar-archive \
    --start-ledger 50000 --end-ledger 60000 --sink-parquet-dir ./parquet_history

  # Replay directly into ClickHouse
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 100000 --end-ledger 200000 --clickhouse-addr 127.0.0.1:9000
```

### prism rewind

Rewind a state file so a stream can replay records

```text
prism rewind [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--back` | uint32 | — | number of ledgers to rewind |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | state file to rewind |
| `--stream-id` | string | — | stream to rewind in a shared state file (optional when the file holds a single stream) |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--to-ledger` | uint32 | — | ledger to replay from |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

### prism serve

Serve live contract events at /events over HTTP SSE or WebSocket. WebSockets also accept /ws.

```text
prism serve [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--aggregate` | bool | — | print rolling throughput (event count, events/sec, unique senders) over a sliding --window instead of each event |
| `--aggregate-interval` | duration | `10s` | how often --aggregate prints a window summary |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable, up to 5 |
| `--contracts-file` | string | — | alias for --watchlist |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--decode-spec` | bool | — | resolve each contract's ABI through RPC and render events with their declared field names (falls back to the wire shape when no spec is published) |
| `--dedup-window` | int | `10000` | drop re-polled duplicate events, remembering this many recent fingerprints (default 10000; 0 disables) |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--exclude-contract` | stringSlice | — | contract ID to exclude; repeatable |
| `--exclude-topic` | stringArray | — | topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable |
| `--fanout-dir` | string | — | write each watched contract's events to its own NDJSON file in this directory, in addition to the main output |
| `--filter-expr` | string | — | client-side boolean expression evaluated against decoded event payloads |
| `--follow` | bool | `true` | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-rate` | float64 | — | maximum events per second to emit (0 disables) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-restarts` | int | — | maximum stream restarts after panics (0 means unlimited) |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `200` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--sample-rate` | float64 | — | fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--spec` | string | — | decode matching events with a local contract spec (.wasm or .json) instead of an RPC lookup |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--topic` | stringArray | — | topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5 |
| `--topic-pattern` | stringArray | — | client-side topic pattern over decoded topics: exact text, "transfer*", "[transfer, *]", "*", "**", "prefix:TEXT", "re:REGEX", or "*" and "?" globs; repeatable |
| `--topic-regex` | stringArray | — | client-side topic rule as segment-index:regexp; repeatable and all rules must match |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--type` | stringSlice | — | event type to include: contract, system or diagnostic (default: all) |
| `--watchlist` | string | — | read contract IDs from this file (one per line, # comments allowed) and hot-reload it while streaming; lifts the 5-contract limit |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--window` | duration | `1m0s` | sliding window length for --aggregate (e.g. 30s, 1m, 5m) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism serve --ws 127.0.0.1:8081
  prism serve --sse 127.0.0.1:8080 --contract CBGSB...
  prism serve --sse 127.0.0.1:8443 --tls-cert /path/to/cert.pem --tls-key /path/to/key.pem --tls-auto-reload
```

### prism simulate

Simulate a base64 TransactionEnvelope at each newly observed ledger
head and report its return value, resource use, footprint, authorization
requirements and diagnostic events. Simulation failures are included verbatim.

```text
prism simulate [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--envelope` | string | — | alias for --tx-envelope |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `1` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--tx-envelope` | string | — | base64 TransactionEnvelope to simulate |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism simulate --tx-envelope AAA... --follow
  prism simulate --envelope AAA... --json --limit 1
```

### prism storage

Stream contract data, contract code and TTL mutations extracted from
transaction metadata.

Every record names the change type, the ledger entry type and, for contract
data, the contract and durability. State-only entries are omitted: they record
what a transaction read, not what it changed.

Contract code and TTL entries are not tied to a contract address, so --contract
omits them and shows only that contract's data. --key narrows contract data to
specific storage keys, given as base64 XDR ScVals; it likewise omits code and
TTL entries. TTL records carry liveUntilLedger, remainingTtl and a ttlWarning
flag when fewer than 1000 ledgers remain.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism storage [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--change` | stringSlice | — | change type to include: created, updated, removed or restored (default: all) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--contract` | stringSlice | — | contract ID to watch; repeatable |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--entry` | stringSlice | — | entry type to include: contract_data, contract_code or ttl (default: all) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--key` | stringSlice | — | contract data storage key to include, as a base64 XDR ScVal; repeatable (AAAAFA== is the instance key) |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow every contract storage mutation
  prism storage --follow

  # Only one contract's persistent data, created or updated
  prism storage --contract CBGSB... --change created --change updated --follow

  # Only the contract instance entry (admin, config) of one contract
  prism storage --contract CBGSB... --key AAAAFA== --follow

  # Contract code and TTL changes, NDJSON into jq
  prism storage --entry contract_code --entry ttl --json | jq -r '.wasmHash'
```

### prism trades

Extract completed classic path-payment executions and Soroban contract events using the common swap topic layout (swap, trader, asset in, asset out; event data contains input and output amounts). Soroban amounts are emitted in raw token units because decimals are contract-specific. Classic offer-book fills outside path payments are not normalized.

```text
prism trades [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--pair` | string | — | asset pair filter in ASSET/ASSET form |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
prism trades --pair XLM/USDC --follow
  prism trades --from 1234567 --json
```

### prism transactions

Stream transactions as ledgers close.

Every transaction is classified as it arrives: the record carries a decoded
status, the account that actually paid the fee, and, for a fee-bump wrapper,
the wrapper and inner transaction details side by side. A failed transaction
also carries its decoded reason, naming the failing operation when the result
identifies one.

--status narrows the stream to successes, failures or both. --trapped narrows
it to Soroban invocations whose contract execution trapped or panicked, which
is a distinct outcome from a malformed invocation or an exceeded resource
limit. --fee-bump keeps only fee-bump wrappers, and --fee-account keeps only
transactions whose fee was paid by a given account, including when the payer
is a muxed address.

Filtering happens after each page is fetched, so the cursor still advances
across suppressed records: a filtered stream is a view of the transaction
stream, not a second stream that could skip history.

With --pg-dsn the position is committed to PostgreSQL as the stream advances,
so an interrupted run resumes where it stopped.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

```text
prism transactions [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--detect-conflicts` | bool | — | annotate Soroban transactions with same-ledger read/write footprint conflicts |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--fee-account` | stringSlice | — | only emit transactions whose fee was paid by this account; G or M address, repeatable |
| `--fee-bump` | bool | — | only emit transactions wrapped in a fee-bump envelope |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--memo` | string | — | include transactions whose sanitized text memo starts with this text |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status` | stringSlice | — | only emit transactions with this status: success or failed (repeatable; default: all) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--trapped` | bool | — | only emit Soroban transactions whose contract execution trapped or panicked |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow every transaction
  prism transactions --follow

  # Only failures, with the decoded reason
  prism transactions --status failed --follow

  # Soroban contract executions that trapped or panicked
  prism transactions --trapped --json | jq -r '.failure.operation'

  # Fee-bump wrappers, showing who paid
  prism transactions --fee-bump --json | jq -r '.feeAccount'

  # Transactions a particular account paid the fee for
  prism transactions --fee-account GBGSB... --follow
```

### prism tx

Fetch a transaction by hash and render it through the lens explain path.

The envelope and result are paired, so the output names which operation
failed and why — the same explanation `lens explain --result` produces,
without the copy-and-paste.

```text
prism tx <hash> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--fail-on-error` | bool | — | exit with a non-zero status when the transaction failed |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit the summary as JSON |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--verbose` | bool | — | include the underlying XDR result-code constants |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
prism tx 3389e9f0a1b2c3...
  prism tx 3389e9f0a1b2c3... --json | jq -r '.headline'
  prism tx 3389e9f0a1b2c3... --fail-on-error
```

### prism version

Print the prism version

```text
prism version [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

### prism wasm

Stream WASM uploads and contract creations by decoding transaction
envelopes.

Soroban emits no system event for deployment, so these records come from the
InvokeHostFunction operation itself. Contract IDs are derived from the network
passphrase; use --network-passphrase when streaming a network other than
testnet.

Failed transactions are skipped unless --include-failed is set.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.

To inspect one deployed contract instead of streaming, use the subcommands:
"dump" saves its verified bytecode and "disasm" summarises the module.

```text
prism wasm [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--adaptive` | bool | — | schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow) |
| `--amqp-exchange` | string | — | AMQP exchange to publish to (default: the default exchange, routing by queue name) |
| `--amqp-queue` | string | — | declare this durable queue and publish records to it instead of stdout; requires --amqp-url |
| `--amqp-routing-key` | string | — | AMQP routing key (default: the queue name) |
| `--amqp-url` | string | — | AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file) |
| `--amqp-url-file` | string | — | read the value of --amqp-url from this file (keeps the secret off the command line) |
| `--backfill-workers` | int | `1` | fetch historical pages concurrently with this many workers when --from is set (1 means sequential) |
| `--batch` | bool | — | buffer records and flush them in batches |
| `--batch-size` | int | `100` | flush a batch after this many records (0 means only the timeout triggers) |
| `--batch-timeout` | duration | `250ms` | flush a batch after this long (0 means only the record count triggers) |
| `--checkpoint` | string | `page` | checkpoint mode: "record" (per record), "page" (per page, default), or "+ 			"ledger" (per ledger). Affects how the state file position is persisted andinterpreted on resume |
| `--clickhouse-addr` | string | — | ClickHouse native TCP endpoint (host:port, default port 9000) |
| `--clickhouse-batch-size` | int | `5000` | ClickHouse bulk insert batch size |
| `--clickhouse-db` | string | `default` | ClickHouse database name |
| `--clickhouse-password` | string | — | ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file) |
| `--clickhouse-password-file` | string | — | read the value of --clickhouse-password from this file (keeps the secret off the command line) |
| `--clickhouse-user` | string | `default` | ClickHouse user |
| `--cloud-batch-bytes` | int | `8388608` | archive a chunk before it exceeds this many bytes |
| `--cloud-batch-records` | int | `1000` | archive a chunk after this many records |
| `--cloud-batch-timeout` | duration | `30s` | archive a partial chunk after this long (0 disables the timer) |
| `--cloud-bucket` | string | — | object store bucket for archival uploads |
| `--cloud-compress` | bool | `true` | gzip archived chunks and name them .ndjson.gz |
| `--cloud-prefix` | string | `prism` | key prefix for archived objects |
| `--cloud-provider` | string | `s3` | object store provider: "s3" or "gcs" |
| `--cloud-region` | string | — | S3 signing region (default us-east-1) |
| `--cloud-url` | string | — | object store endpoint for archival uploads (default GCS: https://storage.googleapis.com) |
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--compact` | bool | — | print only the header line for each record, omitting decoded payloads |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--csv-fields` | string | — | comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value |
| `--dlq-dir` | string | — | write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff |
| `--dlq-file` | string | — | append malformed or undeliverable records to this file as NDJSON instead of stopping the stream |
| `--drain-timeout` | duration | `15s` | how long a shutdown may take to flush records and commit the final cursor |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--dry-run-sinks` | bool | — | validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits) |
| `--follow` | bool | — | keep streaming as new ledgers close, like tail -f |
| `--format` | string | — | output format: csv or tsv (default is human-readable; --json remains supported) |
| `--from` | uint32 | — | start from this ledger and continue forward (default: the latest ledger) |
| `--gap-strategy` | string | `fail` | what to do when retention pruned records: "fail" (exit 2) or "resume" from the oldest retained ledger |
| `--ha-heartbeat` | duration | `5s` | how often the leader renews the lease |
| `--ha-lease-file` | string | — | run as an active-passive pair, taking this lease file as the lock; only the leader streams |
| `--ha-standby-poll` | duration | `200ms` | how often a standby polls for the lease; bounds failover time after the leader exits |
| `--ha-ttl` | duration | `15s` | how long the lease stays valid without a renewal |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--health-port` | int | — | serve /healthz, /readyz and /metrics on this port (0 disables the health server) |
| `--heartbeat` | duration | — | print a line on stderr after this long waiting in silence (with --follow; 0 disables) |
| `--include-failed` | bool | — | include uploads and creations from failed transactions |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--json` | bool | — | emit NDJSON, one record per line |
| `--kafka-brokers` | stringSlice | — | Kafka broker addresses (comma-separated); requires --kafka-topic |
| `--kafka-partition-by` | string | `contract` | Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID |
| `--kafka-topic` | string | — | publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers |
| `--kms-key-id` | string | — | alias for --state-kms-key-id: the key to use in the key management service |
| `--limit` | int | — | stop after this many records (0 means unlimited) |
| `--max-backups` | int | `5` | keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) |
| `--max-gap-recoveries` | int | — | limit how many times --gap-strategy resume may skip ahead (0 means no limit) |
| `--max-lag` | uint32 | — | ledgers the stream may be behind before /readyz reports a failure (0 means no limit) |
| `--max-record-retries` | int | — | retry a failed record this many times before writing it to the dead-letter queue |
| `--max-retries` | int | — | give up after this many consecutive RPC failures (0 means never give up) |
| `--max-size-mb` | int64 | `100` | rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) |
| `--metrics-addr` | string | — | serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090 |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--nats-jetstream` | bool | — | wait for JetStream publish acknowledgements |
| `--nats-subject` | string | `stellar.events.{{.ContractID}}.{{.Topic0}}` | NATS subject template using .ContractID, .Topic0, .ID or .Ledger |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--network-passphrase` | string | `Test SDF Network ; September 2015` | network passphrase used to derive contract IDs |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output-file` | string | — | append records to this file instead of stdout |
| `--page-size` | uint | `100` | how many records to request per RPC call |
| `--parquet-codec` | string | `snappy` | Parquet compression codec: snappy, zstd, gzip, or uncompressed |
| `--parquet-dir` | string | — | alias for --sink-parquet-dir |
| `--parquet-max-mb` | int64 | — | rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only) |
| `--parquet-row-group-size` | int64 | `134217728` | Parquet row group size in bytes (default: 128MB) |
| `--pg-cursor-key` | string | — | cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself) |
| `--pg-dsn` | string | — | PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $PRISM_PG_DSN; also @/path/to/file or --pg-dsn-file; empty disables persistence) |
| `--pg-dsn-file` | string | — | read the value of --pg-dsn from this file (keeps the secret off the command line) |
| `--poll` | duration | `5s` | how long to wait between polls once caught up |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--prune-after` | string | `7d` | drop --state-file history checkpoints older than this, e.g. "7d" or "36h"; the latest checkpoint and the resume cursor are always kept (0 keeps all) |
| `--prune-interval` | duration | `5m0s` | how often to compact the cursor metadata file in the background (0 compacts once) |
| `--prune-keep` | int | `100` | keep at most this many cursor metadata entries per stream (0 keeps all) |
| `--prune-max-age` | duration | — | drop cursor metadata entries older than this (0 keeps entries regardless of age) |
| `--quiet` | bool | — | suppress diagnostic output on stderr; only emit final exit code |
| `--raw` | bool | — | leave XDR base64-encoded instead of decoding it |
| `--resume` | bool | — | resume from the last cursor recorded in --state-file |
| `--retry-backoff` | duration | `500ms` | wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default) |
| `--retry-backoff-max` | duration | `30s` | longest wait between retries of a failed RPC call (0 uses the default) |
| `--rewind` | string | — | step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again |
| `--rotate-compress` | bool | — | gzip rotated output files |
| `--rotate-interval` | duration | — | rotate the output file after this long (0 disables) |
| `--rotate-keep` | int | — | keep at most this many rotated files (0 keeps all) |
| `--rotate-size` | int64 | — | rotate the output file before a write would exceed this many bytes (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--since` | duration | — | start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from) |
| `--sink-amqp-exchange` | string | `stellar.events` | topic exchange to declare; routing keys are contract.<contract_id>.<event_type> |
| `--sink-amqp-queue` | string | `stellar.events` | durable AMQP queue to declare and bind to the exchange |
| `--sink-amqp-url` | string | — | publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file) |
| `--sink-amqp-url-file` | string | — | read the value of --sink-amqp-url from this file (keeps the secret off the command line) |
| `--sink-audit` | string | — | write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file |
| `--sink-audit-checkpoint` | int | `100` | write a signed audit checkpoint every this many records (0 writes one after every record) |
| `--sink-audit-key` | string | — | Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent) |
| `--sink-aws-batch-size` | int | `10` | records per SNS/SQS batch API call (1-10) |
| `--sink-aws-flush-interval` | duration | `250ms` | flush a partial SNS/SQS batch after this interval (0 disables the timer) |
| `--sink-es-api-key` | string | — | Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file) |
| `--sink-es-api-key-file` | string | — | read the value of --sink-es-api-key from this file (keeps the secret off the command line) |
| `--sink-es-batch-size` | int | `100` | records per Elasticsearch bulk request |
| `--sink-es-flush-interval` | duration | `1s` | flush a partial Elasticsearch bulk request after this interval |
| `--sink-es-index` | string | `stellar-events` | base Elasticsearch index; records roll over daily |
| `--sink-es-password` | string | — | Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key) |
| `--sink-es-password-file` | string | — | read the value of --sink-es-password from this file (keeps the secret off the command line) |
| `--sink-es-url` | string | — | Elasticsearch or OpenSearch endpoint for bulk ingestion |
| `--sink-es-username` | string | — | Elasticsearch basic-auth username |
| `--sink-fanout-async` | bool | — | give each extra sink its own buffered worker, so a slow destination cannot block the fast ones |
| `--sink-fanout-buffer` | int | `256` | per-sink buffer for --sink-fanout-async |
| `--sink-fanout-dlq` | string | — | NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq |
| `--sink-fanout-overflow` | string | `block` | what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" |
| `--sink-file-rotate` | string | — | also write records to this file, rotating on size or date boundaries |
| `--sink-file-rotate-compress` | bool | `true` | gzip rotated --sink-file-rotate archives in the background |
| `--sink-nats` | string | — | NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file) |
| `--sink-nats-file` | string | — | read the value of --sink-nats from this file (keeps the secret off the command line) |
| `--sink-nats-url` | string | — | alias for --sink-nats |
| `--sink-nats-url-file` | string | — | read the value of --sink-nats-url from this file (keeps the secret off the command line) |
| `--sink-parquet-dir` | string | — | write partitioned Parquet files under this directory |
| `--sink-pubsub-topic` | string | — | Google Pub/Sub topic as projects/PROJECT/topics/TOPIC |
| `--sink-region` | string | — | AWS region (uses SDK defaults when empty) |
| `--sink-sns-topic` | string | — | AWS SNS topic ARN |
| `--sink-sqs-queue` | string | — | AWS SQS queue URL |
| `--sink-syslog` | string | — | alias for --syslog-address |
| `--sink-zmq` | string | — | deprecated alias for --sink-zmq-pub |
| `--sink-zmq-pub` | string | — | bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc) |
| `--sse` | string | — | alias for --serve-sse |
| `--state-file` | string | — | record cursor metadata in this file, so a later run can resume from it |
| `--state-kms-key-id` | string | — | the key to use in the key management service (an ARN for AWS, a resource name for GCP) |
| `--state-kms-provider` | string | — | encrypt the state file with a key management service: "aws" or "gcp" |
| `--state-kms-region` | string | — | region of the AWS key (default us-east-1, else $AWS_REGION) |
| `--state-kms-token-env` | string | `GOOGLE_OAUTH_ACCESS_TOKEN` | environment variable holding the OAuth token used to reach the GCP key service |
| `--state-passphrase-env` | string | — | encrypt the state file with a passphrase read from this environment variable |
| `--state-passphrase-file` | string | — | encrypt the state file with a passphrase read from this file |
| `--state-pg` | string | — | alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file) |
| `--state-pg-file` | string | — | read the value of --state-pg from this file (keeps the secret off the command line) |
| `--state-redis-key` | string | — | Redis key for durable cursor metadata (default prism:cursor:<stream_name>) |
| `--state-redis-url` | string | — | Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file) |
| `--state-redis-url-file` | string | — | read the value of --state-redis-url from this file (keeps the secret off the command line) |
| `--stats` | bool | — | print a run summary on exit: records processed, duplicates dropped, retries and elapsed time |
| `--stats-bar` | bool | — | deprecated alias for --status-bar (with --follow and a terminal stdout) |
| `--status-bar` | bool | `true` | show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal) |
| `--stream-id` | string | — | name this stream's partition in --state-file, so several prism processes can share one file (default: a hash of the command, its arguments and its filters) |
| `--syslog-address` | string | — | send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514 |
| `--syslog-app` | string | `prism` | syslog APP-NAME / SYSLOG_IDENTIFIER |
| `--syslog-facility` | string | `local0` | syslog facility (local0..local7, user, daemon, ...) |
| `--syslog-format` | string | `rfc5424` | syslog message format: "rfc5424" or "journald" |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--tsv` | bool | — | write tab-separated output (equivalent to --format tsv) |
| `--webhook-batch-size` | int | `50` | records per webhook POST |
| `--webhook-batch-timeout` | duration | `250ms` | POST a partial webhook batch after this long |
| `--webhook-concurrency` | int | `4` | concurrent webhook delivery workers |
| `--webhook-max-retries` | int | `3` | retry a failed webhook delivery this many times (-1 disables retries) |
| `--webhook-secret` | string | — | HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file) |
| `--webhook-secret-file` | string | — | read the value of --webhook-secret from this file (keeps the secret off the command line) |
| `--webhook-timeout` | duration | `250ms` | deprecated alias for --webhook-batch-timeout |
| `--webhook-url` | string | — | POST batches of records as JSON to this HTTP(S) endpoint |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |
| `--zmq-topic` | string | `{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}` | ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger |

```console
# Follow deployments and uploads on testnet
  prism wasm --follow

  # Mainnet, including attempts that failed
  prism wasm --follow --include-failed \
    --network-passphrase "Public Global Stellar Network ; September 2015"

  # Just the JSON stream
  prism wasm --follow --json | jq -r 'select(.action=="create") | .contract'

  # Save a deployed contract's verified bytecode
  prism wasm dump CBGSB... --output contract.wasm

  # Summarise its sections, imports, exports and memory limits
  prism wasm disasm CBGSB...
```

#### prism wasm disasm

Fetch a contract's bytecode and print its structure: the section table,
function types, host imports, exports, tables and memory page limits.

This is a structural disassembly, not a decompiler: it reports what the module
declares rather than instruction-level code, which is enough to see what a
contract imports from the host environment and how much memory it asks for.

```text
prism wasm disasm <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
prism wasm disasm CBGSB...
```

#### prism wasm dump

Fetch the WASM module the contract instance points at and save it to a
file, so it can be audited, decompiled or re-hashed offline.

The lookup is two RPC calls: the contract instance names the WASM hash, and the
code entry carries the bytecode. The SHA-256 of the bytecode must equal that
hash; on any mismatch nothing is written and the command fails.

```text
prism wasm dump <contract-id> [flags]
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--color` | string | `auto` | when to colourise output: "auto", "always" or "never" |
| `--config` | string | — | explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md |
| `--dry-run` | bool | — | validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming |
| `--header` | stringArray | — | custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS) |
| `--insecure-skip-network-check` | bool | — | skip RPC network passphrase validation |
| `--metrics-port` | int | — | serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence) |
| `--network` | string | `testnet` | expected Stellar network: testnet, mainnet, futurenet, or standalone |
| `--otel-endpoint` | string | — | OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing) |
| `--otel-sample-rate` | float64 | `1` | fraction of traces to sample, between 0 and 1 |
| `--output` | string | — | file to write the verified bytecode to (required) |
| `--pprof-port` | int | — | serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables) |
| `--rpc-timeout` | duration | `30s` | timeout for a single RPC call |
| `--rpc-url` | stringArray | — | Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org) |
| `--serve-grpc` | string | — | serve gRPC PrismStream at this listen address |
| `--serve-sse` | string | — | broadcast SSE at this listen address (/events); retains 1024 records for replay |
| `--sse` | string | — | alias for --serve-sse |
| `--tls-auto-reload` | bool | — | dynamically reload TLS certificate on file change |
| `--tls-cert` | string | — | path to TLS certificate file (PEM) |
| `--tls-key` | string | — | path to TLS private key file (PEM) |
| `--wire-log` | string | — | write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr) |
| `--wire-log-max-body` | int64 | — | maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture) |
| `--ws` | string | — | broadcast WebSocket events at this listen address (/events or /ws) |

```console
prism wasm dump CBGSB... --output contract.wasm
  prism wasm dump CBGSB... -o contract.wasm
```
<!-- END GENERATED COMMANDS -->

## Configuration (`config`)

There is no `prism config` subcommand. Configuration is a layer under every
command:

1. flags on the command line,
2. `PRISM_<FLAG_NAME>` environment variables,
3. a config file (`--config FILE`, or `<user config dir>/prism/config.yaml`
   with `./.prism.yaml` merged over it),
4. built-in defaults.

The first source that sets a flag wins. The file format, every key, and the
complete environment variable list are in
[config_options.md](config_options.md).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Error: invalid flags, unreachable RPC after `--max-retries`, sink failure, unhealthy `prism health` |
| 2 | A specific negative outcome: the stream gapped, or `prism tx --fail-on-error` found a failed transaction |

