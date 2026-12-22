## prism dlq

Replay dead-lettered records from a DLQ file or directory

### Synopsis

Replay dead-lettered records captured in the dead letter queue.

The command reads DLQ entries from a file (--dlq-file) or directory (--dlq-dir),
filters them by stage, since ledger, or record ID, and re-emits them through
the same sink chain used by streaming commands.

Entries with stage: "flush" (no record) are silently skipped.

Records can be filtered with:
  --stage <stage>       only entries with this stage ("validation", "delivery", "flush")
  --since <ledger>      only entries from this ledger sequence onwards
  --record-id <id>      only entries with this record ID

By default, replayed records are written to the same sink type that captured
them originally. Use --dry-run to print what would be sent without actually
emitting records.

On success, replayed entries are moved to <file>.replayed (or deleted with --delete).
Failed entries stay with an incremented attempt count.

Examples:
  # Replay from a DLQ file into the default sink
  prism dlq replay /var/lib/prism/events.dlq.ndjson

  # Replay from a directory, dry-run mode
  prism dlq replay /var/lib/prism/dlq/ --dry-run

  # Replay only delivery-stage failures
  prism dlq replay /var/lib/prism/events.dlq.ndjson --stage delivery

  # Delete successfully replayed entries
  prism dlq replay /var/lib/prism/events.dlq.ndjson --delete

```
prism dlq replay <file|dir> [flags]
```

### Options

```
      --alert-pagerduty-endpoint string                  override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue)
      --alert-pagerduty-routing-key string               PagerDuty Events API v2 routing key for alert dispatch (default $PRISM_ALERT_PAGERDUTY_ROUTING_KEY; also @/path/to/file or --alert-pagerduty-routing-key-file)
      --alert-pagerduty-routing-key-file string          read the value of --alert-pagerduty-routing-key from this file (keeps the secret off the command line)
      --alert-rule stringArray                           alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...)
      --alert-telegram-chat-id string                    Telegram chat or channel ID for alert dispatch
      --alert-telegram-endpoint string                   override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage)
      --alert-telegram-token string                      Telegram Bot API token for alert dispatch (default $PRISM_ALERT_TELEGRAM_TOKEN; also @/path/to/file or --alert-telegram-token-file)
      --alert-telegram-token-file string                 read the value of --alert-telegram-token from this file (keeps the secret off the command line)
      --clickhouse-addr string                           ClickHouse native TCP endpoint (host:port, default port 9000)
      --clickhouse-batch-size int                        ClickHouse bulk insert batch size (default 5000)
      --clickhouse-db string                             ClickHouse database name (default "default")
      --clickhouse-password string                       ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file)
      --clickhouse-password-file string                  read the value of --clickhouse-password from this file (keeps the secret off the command line)
      --clickhouse-user string                           ClickHouse user (default "default")
      --cloud-batch-bytes int                            archive a chunk before it exceeds this many bytes (default 8388608)
      --cloud-batch-records int                          archive a chunk after this many records (default 1000)
      --cloud-batch-timeout duration                     archive a partial chunk after this long (0 disables the timer) (default 30s)
      --cloud-bucket string                              object store bucket for archival uploads
      --cloud-compress                                   gzip archived chunks and name them .ndjson.gz (default true)
      --cloud-prefix string                              key prefix for archived objects (default "prism")
      --cloud-provider string                            object store provider: "s3" or "gcs" (default "s3")
      --cloud-region string                              S3 signing region (default us-east-1)
      --cloud-url string                                 object store endpoint for archival uploads (default GCS: https://storage.googleapis.com)
      --delete                                           delete successfully replayed entries instead of moving to .replayed
      --dlq-dir string                                   path to the DLQ directory (one file per record)
      --dlq-file string                                  path to the DLQ NDJSON file
      --dry-run                                          print what would be sent without emitting
  -h, --help                                             help for dlq
      --json                                             emit NDJSON, one record per line
      --max-backups int                                  keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all) (default 5)
      --max-size-mb int                                  rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation) (default 100)
      --metrics-addr string                              serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090
      --nats-jetstream                                   wait for JetStream publish acknowledgements
      --nats-subject string                              NATS subject template using .ContractID, .Topic0, .ID or .Ledger (default "stellar.events.{{.ContractID}}.{{.Topic0}}")
      --parquet-codec string                             Parquet compression codec: snappy, zstd, gzip, or uncompressed (default "snappy")
      --parquet-dir string                               alias for --sink-parquet-dir
      --parquet-max-mb int                               rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only)
      --parquet-row-group-size int                       Parquet row group size in bytes (default: 128MB) (default 134217728)
      --pubsub-ordering string                           Pub/Sub message ordering key mode: contract or none (default "contract")
      --raw                                              leave XDR base64-encoded instead of decoding it
      --record-id string                                 only entries with this record ID
      --since string                                     only entries from this ledger sequence onwards
      --sink-amqp-exchange string                        topic exchange to declare; routing keys are contract.<contract_id>.<event_type> (default "stellar.events")
      --sink-amqp-queue string                           durable AMQP queue to declare and bind to the exchange (default "stellar.events")
      --sink-amqp-url string                             publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file)
      --sink-amqp-url-file string                        read the value of --sink-amqp-url from this file (keeps the secret off the command line)
      --sink-audit string                                write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file
      --sink-audit-checkpoint int                        write a signed audit checkpoint every this many records (0 writes one after every record) (default 100)
      --sink-audit-key string                            Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent)
      --sink-aws-batch-size int                          records per SNS/SQS batch API call (1-10) (default 10)
      --sink-aws-flush-interval duration                 flush a partial SNS/SQS batch after this interval (0 disables the timer) (default 250ms)
      --sink-azure-client-id string                      Entra ID client ID for service principal authentication
      --sink-azure-client-secret string                  Entra ID client secret (default $PRISM_AZURE_CLIENT_SECRET; prefer a file/env secret)
      --sink-azure-client-secret-file string             read the value of --sink-azure-client-secret from this file (keeps the secret off the command line)
      --sink-azure-connection-string string              Azure SAS connection string (default $PRISM_AZURE_CONNECTION_STRING; prefer --sink-azure-connection-string-file, @/path or env)
      --sink-azure-connection-string-file string         read the value of --sink-azure-connection-string from this file (keeps the secret off the command line)
      --sink-azure-event-hub string                      Azure Event Hub name to publish records to
      --sink-azure-event-hub-batch-size int              maximum records per Azure Event Hubs batch (default 50)
      --sink-azure-event-hub-initial-backoff duration    initial Azure Event Hubs retry backoff (default 200ms)
      --sink-azure-event-hub-max-backoff duration        maximum Azure Event Hubs retry backoff (default 5s)
      --sink-azure-event-hub-max-retries int             retries for transient Azure Event Hubs failures (default 3)
      --sink-azure-event-hub-timeout duration            timeout for one Azure Event Hubs send attempt (default 30s)
      --sink-azure-flush-interval duration               flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer) (default 250ms)
      --sink-azure-managed-identity                      authenticate with an Azure managed identity instead of the default credential chain
      --sink-azure-managed-identity-client-id string     client ID of a user-assigned Azure managed identity
      --sink-azure-namespace string                      Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net
      --sink-azure-servicebus-batch-size int             maximum records per Azure Service Bus batch (default 50)
      --sink-azure-servicebus-initial-backoff duration   initial Azure Service Bus retry backoff (default 200ms)
      --sink-azure-servicebus-max-backoff duration       maximum Azure Service Bus retry backoff (default 5s)
      --sink-azure-servicebus-max-retries int            retries for transient Azure Service Bus failures (default 3)
      --sink-azure-servicebus-queue string               Azure Service Bus queue name to publish records to
      --sink-azure-servicebus-timeout duration           timeout for one Azure Service Bus send attempt (default 30s)
      --sink-azure-servicebus-topic string               Azure Service Bus topic name to publish records to
      --sink-azure-tenant-id string                      Entra ID tenant ID for service principal authentication
      --sink-es-api-key string                           Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $PRISM_ES_API_KEY; also @/path/to/file or --sink-es-api-key-file)
      --sink-es-api-key-file string                      read the value of --sink-es-api-key from this file (keeps the secret off the command line)
      --sink-es-batch-size int                           records per Elasticsearch bulk request (default 100)
      --sink-es-flush-interval duration                  flush a partial Elasticsearch bulk request after this interval (default 1s)
      --sink-es-index string                             base Elasticsearch index; records roll over daily (default "stellar-events")
      --sink-es-password string                          Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key)
      --sink-es-password-file string                     read the value of --sink-es-password from this file (keeps the secret off the command line)
      --sink-es-url string                               Elasticsearch or OpenSearch endpoint for bulk ingestion
      --sink-es-username string                          Elasticsearch basic-auth username
      --sink-fanout-async                                give each extra sink its own buffered worker, so a slow destination cannot block the fast ones
      --sink-fanout-buffer int                           per-sink buffer for --sink-fanout-async (default 256)
      --sink-fanout-dlq string                           NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq
      --sink-fanout-overflow string                      what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq" (default "block")
      --sink-file-rotate string                          also write records to this file, rotating on size or date boundaries
      --sink-file-rotate-compress                        gzip rotated --sink-file-rotate archives in the background (default true)
      --sink-nats string                                 NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file)
      --sink-nats-file string                            read the value of --sink-nats from this file (keeps the secret off the command line)
      --sink-nats-url string                             alias for --sink-nats
      --sink-nats-url-file string                        read the value of --sink-nats-url from this file (keeps the secret off the command line)
      --sink-parquet-dir string                          write partitioned Parquet files under this directory
      --sink-pubsub-topic string                         Google Pub/Sub topic as projects/PROJECT/topics/TOPIC
      --sink-region string                               AWS region (uses SDK defaults when empty)
      --sink-sns-topic string                            AWS SNS topic ARN
      --sink-sqlite string                               also write records to this embedded SQLite database (pure Go, no CGO)
      --sink-sqlite-batch-size int                       records per SQLite write transaction (default 100)
      --sink-sqlite-flush-interval duration              flush a partial SQLite batch after this interval (default 2s)
      --sink-sqlite-flush-timeout duration               timeout for one SQLite write transaction (default 30s)
      --sink-sqlite-retention-max-age duration           delete SQLite records older than this duration (0 keeps all)
      --sink-sqlite-retention-max-records int            keep at most this many newest SQLite records (0 keeps all)
      --sink-sqlite-table string                         SQLite destination table (default "prism_records")
      --sink-sqs-queue string                            AWS SQS queue URL
      --sink-syslog string                               alias for --syslog-address
      --sink-zmq string                                  deprecated alias for --sink-zmq-pub
      --sink-zmq-pub string                              bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc)
      --stage string                                     only entries with this stage ("validation", "delivery", "flush")
      --syslog-address string                            send records to a syslog socket, e.g. unixgram:///dev/log or udp://host:514
      --syslog-app string                                syslog APP-NAME / SYSLOG_IDENTIFIER (default "prism")
      --syslog-facility string                           syslog facility (local0..local7, user, daemon, ...) (default "local0")
      --syslog-format string                             syslog message format: "rfc5424" or "journald" (default "rfc5424")
      --timescale-batch-size int                         rows per TimescaleDB COPY transaction (default 500)
      --timescale-cursor-key string                      cursor key for transactional TimescaleDB state (default the stream state key)
      --timescale-cursor-table string                    table holding transactional TimescaleDB cursor rows (default "prism_cursors")
      --timescale-dsn string                             PostgreSQL/TimescaleDB DSN for row ingestion (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file)
      --timescale-dsn-file string                        read the value of --timescale-dsn from this file (keeps the secret off the command line)
      --timescale-flush-interval duration                flush a partial TimescaleDB batch after this interval (default 2s)
      --timescale-table string                           PostgreSQL/TimescaleDB destination table (optionally schema.table) (default "prism_records")
      --timescale-transactional-cursor                   commit each TimescaleDB page and its stream cursor in one transaction (opt-in)
      --webhook-batch-size int                           records per webhook POST (default 50)
      --webhook-batch-timeout duration                   POST a partial webhook batch after this long (default 250ms)
      --webhook-concurrency int                          concurrent webhook delivery workers (default 4)
      --webhook-initial-backoff duration                 initial webhook retry backoff (doubles per attempt) (default 100ms)
      --webhook-max-backoff duration                     maximum webhook retry backoff (default 5s)
      --webhook-max-retries int                          retry a failed webhook delivery this many times (-1 disables retries) (default 3)
      --webhook-request-timeout duration                 timeout for a single webhook HTTP request (default 10s)
      --webhook-secret string                            HMAC-SHA256 secret for X-Prism-Signature (default $PRISM_WEBHOOK_SECRET; also @/path/to/file or --webhook-secret-file)
      --webhook-secret-file string                       read the value of --webhook-secret from this file (keeps the secret off the command line)
      --webhook-url string                               POST batches of records as JSON to this HTTP(S) endpoint
      --zmq-topic string                                 ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger (default "{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}")
```

### Options inherited from parent commands

```
      --color string                  when to colourise output: "auto", "always" or "never" (default "auto")
      --config string                 explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md
  -H, --header stringArray            custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $PRISM_HEADERS)
      --highlight string              alias for --highlight-regex
      --highlight-regex string        highlight terminal text matching this regular expression
      --insecure-skip-network-check   skip RPC network passphrase validation
      --metrics-port int              serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence)
      --network string                expected Stellar network: testnet, mainnet, futurenet, or standalone (default "testnet")
      --otel-endpoint string          OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry)
      --otel-metrics                  export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set (default true)
      --otel-sample-rate float        fraction of traces to sample, between 0 and 1 (default 1)
      --pprof-port int                serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables)
      --rpc-max-lag uint32            maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing (default 10)
      --rpc-timeout duration          timeout for a single RPC call (default 30s)
      --rpc-url stringArray           Soroban RPC endpoint; repeat for a failover pool (default $SOROBAN_RPC_URL, else https://soroban-testnet.stellar.org)
      --rules string                  load dynamic event alert rules from a YAML file
      --serve-auth-token string       require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN)
      --serve-grpc string             serve gRPC PrismStream at this listen address
      --serve-sse string              broadcast SSE at this listen address (/events); retains 1024 records for replay
      --serve-ws string               broadcast WebSocket events at this listen address (/events or /ws)
      --sse string                    alias for --serve-sse
      --strict-protocol               exit with an error before streaming if the RPC reports a protocol version newer than the supported range
      --tls-auto-reload               dynamically reload TLS certificate on file change
      --tls-cert string               path to TLS certificate file (PEM)
      --tls-client-ca string          require and verify client certificates signed by this CA (PEM); enables mTLS
      --tls-key string                path to TLS private key file (PEM)
      --wire-log string               write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr)
      --wire-log-max-body int         maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture)
      --ws string                     alias for --serve-ws
```

### SEE ALSO

* [prism](prism.md)	 - Tail, filter and decode live Stellar and Soroban data

