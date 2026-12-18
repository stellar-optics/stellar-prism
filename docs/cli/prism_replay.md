## prism replay

Stream historical ledgers from Stellar history archive buckets

### Synopsis

Download and parse historical ledger close metadata directly from Stellar
history archive buckets (GZ/XDR files) offline, without contacting live RPC nodes.

Historical records can be streamed to stdout or fanned out into any configured sink
(Parquet, ClickHouse, PostgreSQL, Kafka, etc.).

```
prism replay --archive-url <url> --start-ledger <N> --end-ledger <M> [sink_flags] [flags]
```

### Examples

```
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

### Options

```
      --archive-url string                 base URL or filesystem path of Stellar history archive
      --clickhouse-addr string             ClickHouse native TCP endpoint (host:port, default port 9000)
      --clickhouse-batch-size int          ClickHouse bulk insert batch size (default 5000)
      --clickhouse-db string               ClickHouse database name (default "default")
      --clickhouse-password string         ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file)
      --clickhouse-password-file string    read the value of --clickhouse-password from this file (keeps the secret off the command line)
      --clickhouse-user string             ClickHouse user (default "default")
      --cloud-batch-bytes int              archive a chunk before it exceeds this many bytes (default 8388608)
      --cloud-batch-records int            archive a chunk after this many records (default 1000)
      --cloud-batch-timeout duration       archive a partial chunk after this long (0 disables the timer) (default 30s)
      --cloud-bucket string                object store bucket for archival uploads
      --cloud-compress                     gzip archived chunks and name them .ndjson.gz (default true)
      --cloud-prefix string                key prefix for archived objects (default "prism")
      --cloud-provider string              object store provider: "s3" or "gcs" (default "s3")
      --cloud-region string                S3 signing region (default us-east-1)
      --cloud-url string                   object store endpoint for archival uploads (default GCS: https://storage.googleapis.com)
      --concurrency int                    concurrent download workers (default 4)
      --end-ledger uint32                  end ledger sequence (inclusive)
  -h, --help                               help for replay
      --json                               emit NDJSON, one record per line
      --max-backups int                    keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) (default 5)
      --max-size-mb int                    rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) (default 100)
      --metrics-addr string                serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090
      --nats-jetstream                     wait for JetStream publish acknowledgements
      --nats-subject string                NATS subject template using .ContractID, .Topic0, .ID or .Ledger (default "stellar.events.{{.ContractID}}.{{.Topic0}}")
      --parquet-codec string               Parquet compression codec: snappy, zstd, gzip, or uncompressed (default "snappy")
      --parquet-dir string                 alias for --sink-parquet-dir
      --parquet-max-mb int                 rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only)
      --parquet-row-group-size int         Parquet row group size in bytes (default: 128MB) (default 134217728)
      --raw                                leave XDR base64-encoded instead of decoding it
      --sink-amqp-exchange string          topic exchange to declare; routing keys are contract.<contract_id>.<event_type> (default "stellar.events")
      --sink-amqp-queue string             durable AMQP queue to declare and bind to the exchange (default "stellar.events")
      --sink-amqp-url string               publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file)
      --sink-amqp-url-file string          read the value of --sink-amqp-url from this file (keeps the secret off the command line)
      --sink-audit string                  write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file
      --sink-audit-checkpoint int          write a signed audit checkpoint every this many records (0 writes one after every record) (default 100)
      --sink-audit-key string              Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent)
      --sink-aws-batch-size int            records per SNS/SQS batch API call (1-10) (default 10)
      --sink-aws-flush-interval duration   flush a partial SNS/SQS batch after this interval (0 disables the timer) (default 250ms)
      --sink-es-api-key string             Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file)
      --sink-es-api-key-file string        read the value of --sink-es-api-key from this file (keeps the secret off the command line)
      --sink-es-batch-size int             records per Elasticsearch bulk request (default 100)
      --sink-es-flush-interval duration    flush a partial Elasticsearch bulk request after this interval (default 1s)
      --sink-es-index string               base Elasticsearch index; records roll over daily (default "stellar-events")
      --sink-es-password string            Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key)
      --sink-es-password-file string       read the value of --sink-es-password from this file (keeps the secret off the command line)
      --sink-es-url string                 Elasticsearch or OpenSearch endpoint for bulk ingestion
      --sink-es-username string            Elasticsearch basic-auth username
      --sink-fanout-async                  give each extra sink its own buffered worker, so a slow destination cannot block the fast ones
      --sink-fanout-buffer int             per-sink buffer for --sink-fanout-async (default 256)
      --sink-fanout-dlq string             NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq
      --sink-fanout-overflow string        what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" (default "block")
      --sink-file-rotate string            also write records to this file, rotating on size or date boundaries
      --sink-file-rotate-compress          gzip rotated --sink-file-rotate archives in the background (default true)
      --sink-nats string                   NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file)
      --sink-nats-file string              read the value of --sink-nats from this file (keeps the secret off the command line)
      --sink-nats-url string               alias for --sink-nats
      --sink-nats-url-file string          read the value of --sink-nats-url from this file (keeps the secret off the command line)
      --sink-parquet-dir string            write partitioned Parquet files under this directory
      --sink-pubsub-topic string           Google Pub/Sub topic as projects/PROJECT/topics/TOPIC
      --sink-region string                 AWS region (uses SDK defaults when empty)
      --sink-sns-topic string              AWS SNS topic ARN
      --sink-sqs-queue string              AWS SQS queue URL
      --sink-syslog string                 alias for --syslog-address
      --sink-zmq string                    deprecated alias for --sink-zmq-pub
      --sink-zmq-pub string                bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc)
      --start-ledger uint32                start ledger sequence (inclusive)
      --syslog-address string              send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514
      --syslog-app string                  syslog APP-NAME / SYSLOG_IDENTIFIER (default "prism")
      --syslog-facility string             syslog facility (local0..local7, user, daemon, ...) (default "local0")
      --syslog-format string               syslog message format: "rfc5424" or "journald" (default "rfc5424")
      --webhook-batch-size int             records per webhook POST (default 50)
      --webhook-batch-timeout duration     POST a partial webhook batch after this long (default 250ms)
      --webhook-concurrency int            concurrent webhook delivery workers (default 4)
      --webhook-max-retries int            retry a failed webhook delivery this many times (-1 disables retries) (default 3)
      --webhook-secret string              HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file)
      --webhook-secret-file string         read the value of --webhook-secret from this file (keeps the secret off the command line)
      --webhook-url string                 POST batches of records as JSON to this HTTP(S) endpoint
      --zmq-topic string                   ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger (default "{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}")
```

### Options inherited from parent commands

```
      --color string                  when to colourise output: "auto", "always" or "never" (default "auto")
      --config string                 explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md
      --dry-run                       validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming
  -H, --header stringArray            custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS)
      --insecure-skip-network-check   skip RPC network passphrase validation
      --metrics-port int              serve Prometheus metrics at /metrics on this port, e.g. 9090 (0 disables; --metrics-addr takes precedence)
      --network string                expected Stellar network: testnet, mainnet, futurenet, or standalone (default "testnet")
      --otel-endpoint string          OTLP/HTTP trace collector URL, for example http://localhost:4318/v1/traces (empty disables tracing)
      --otel-sample-rate float        fraction of traces to sample, between 0 and 1 (default 1)
      --pprof-port int                serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables)
      --rpc-timeout duration          timeout for a single RPC call (default 30s)
      --rpc-url stringArray           Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org)
      --serve-grpc string             serve gRPC PrismStream at this listen address
      --serve-sse string              broadcast SSE at this listen address (/events); retains 1024 records for replay
      --sse string                    alias for --serve-sse
      --tls-auto-reload               dynamically reload TLS certificate on file change
      --tls-cert string               path to TLS certificate file (PEM)
      --tls-key string                path to TLS private key file (PEM)
      --wire-log string               write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr)
      --wire-log-max-body int         maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture)
      --ws string                     broadcast WebSocket events at this listen address (/events or /ws)
```

### SEE ALSO

* [prism](prism.md)	 - Tail, filter and decode live Stellar and Soroban data

