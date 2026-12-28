package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// Environment variables for credentials, so a secret never appears in a
// process listing or shell history.
const (
	webhookSecretEnvVar      = "PRISM_WEBHOOK_SECRET"
	esAPIKeyEnvVar           = "PRISM_ES_API_KEY"
	timescaleDSNEnvVar       = "PRISM_TIMESCALE_DSN"
	alertTelegramTokenEnvVar = "PRISM_ALERT_TELEGRAM_TOKEN"
	alertPagerDutyKeyEnvVar  = "PRISM_ALERT_PAGERDUTY_ROUTING_KEY"
	gcsTokenEnvVar           = "GOOGLE_OAUTH_ACCESS_TOKEN"
	awsAccessKeyEnvVar       = "AWS_ACCESS_KEY_ID"
	awsSecretKeyEnvVar       = "AWS_SECRET_ACCESS_KEY"
	awsSessionEnvVar         = "AWS_SESSION_TOKEN"
	azureConnStringEnvVar    = "PRISM_AZURE_CONNECTION_STRING"
	azureClientSecretEnvVar  = "PRISM_AZURE_CLIENT_SECRET"
)

// sinkFlags are the optional non-stdout destinations shared by streaming
// commands. Every one is off unless its flag is set, so default behaviour is
// unchanged and no network is touched.
type sinkFlags struct {
	webhookURL                string
	webhookSecret             string
	webhookBatch              int
	webhookTimeout            time.Duration
	webhookConcurrency        int
	webhookMaxRetry           int
	webhookRequestTimeout     time.Duration
	webhookInitialBackoff     time.Duration
	webhookMaxBackoff         time.Duration
	cloudURL                  string
	cloudProvider             string
	cloudBucket               string
	cloudPrefix               string
	cloudRegion               string
	cloudPathStyle            bool
	cloudRecords              int
	cloudBytes                int
	cloudTimeout              time.Duration
	cloudCompress             bool
	metricsAddr               string
	fileRotatePath            string
	fileRotateMaxMB           int64
	fileRotateBackups         int
	fileRotateCompress        bool
	syslogAddress             string
	syslogFormat              string
	syslogFacility            string
	syslogAppName             string
	esURL                     string
	esIndex                   string
	esUsername                string
	esPassword                string
	esAPIKey                  string
	esBatchSize               int
	esFlushInterval           time.Duration
	esMaxResponseBytes        int64
	natsURL                   string
	natsSubject               string
	natsJetStream             bool
	zmqPubEndpoint            string
	zmqEndpoint               string
	zmqTopic                  string
	auditFile                 string
	auditKeyFile              string
	auditCheckpoint           int
	parquetDir                string
	parquetCodec              string
	parquetRowGroupSize       int64
	parquetMaxSizeMB          int64
	amqpURL                   string
	amqpQueue                 string
	amqpExchange              string
	fanoutAsync               bool
	fanoutBuffer              int
	fanoutOverflow            string
	fanoutDLQPath             string
	failurePolicy             string
	failureDLQPath            string
	breakerThreshold          int
	breakerCooldown           time.Duration
	clickhouseAddr            string
	clickhouseDB              string
	clickhouseUser            string
	clickhousePassword        string
	clickhouseBatchSize       int
	clickhouseTLS             bool
	clickhouseTLSCA           string
	clickhouseTLSCert         string
	clickhouseTLSKey          string
	clickhouseTLSServerName   string
	clickhouseTLSInsecure     bool
	sqsQueue                  string
	snsTopic                  string
	awsRegion                 string
	awsBatchSize              int
	awsFlushInterval          time.Duration
	kinesisStream             string
	kinesisPartitionBy        string
	kinesisEndpoint           string
	kinesisBatchSize          int
	kinesisFlushInterval      time.Duration
	kinesisMaxRetries         int
	redisURL                  string
	redisStream               string
	redisMaxLen               int64
	redisAutoID               bool
	redisBatchSize            int
	redisFlushInterval        time.Duration
	pubsubTopic               string
	pubsubOrdering            string
	timescaleDSN              string
	timescaleTable            string
	timescaleBatchSize        int
	timescaleFlushInterval    time.Duration
	timescaleTransactional    bool
	timescaleCursorKey        string
	timescaleCursorTable      string
	timescaleLeaseTable       string
	timescaleLeaseName        string
	sqlitePath                string
	sqliteTable               string
	sqliteBatchSize           int
	sqliteFlushInterval       time.Duration
	sqliteFlushTimeout        time.Duration
	sqliteRetentionMaxAge     time.Duration
	sqliteRetentionRecords    int64
	azureNamespace            string
	azureConnectionString     string
	azureTenantID             string
	azureClientID             string
	azureClientSecret         string
	azureManagedIdentity      bool
	azureManagedIdentityID    string
	azureEventHubName         string
	azureEventHubBatchSize    int
	azureEventHubTimeout      time.Duration
	azureEventHubMaxRetries   int
	azureEventHubBackoff      time.Duration
	azureEventHubMaxBackoff   time.Duration
	azureServiceBusQueue      string
	azureServiceBusTopic      string
	azureServiceBusBatchSize  int
	azureServiceBusTimeout    time.Duration
	azureServiceBusRetries    int
	azureServiceBusBackoff    time.Duration
	azureServiceBusMaxBackoff time.Duration
	azureFlushInterval        time.Duration
	alertRules                []string
	alertTelegramToken        string
	alertTelegramChatID       string
	alertTelegramEndpoint     string
	alertPagerDutyRoutingKey  string
	alertPagerDutyEndpoint    string
	execCommand               string
	execArgs                  []string
	execEnv                   []string
	execInheritEnv            bool
	execDir                   string
	execAck                   bool
	execRestart               string
	execMaxRestarts           int
	execBackoff               time.Duration
	execMaxBackoff            time.Duration
	execTimeout               time.Duration
	execShutdownTimeout       time.Duration
	metrics                   *sink.Prometheus
	otelMetrics               *sink.OTelMetrics
	constructedSinks          []io.Closer
}

// execFlagNames are the --sink-exec-* options, which mean nothing without
// --sink-exec.
var execFlagNames = []string{
	"sink-exec-arg", "sink-exec-env", "sink-exec-inherit-env", "sink-exec-dir",
	"sink-exec-ack", "sink-exec-restart", "sink-exec-max-restarts",
	"sink-exec-backoff", "sink-exec-max-backoff", "sink-exec-timeout",
	"sink-exec-shutdown-timeout",
}

// newTimescaleSink is overridden in tests to inject a fake TimescaleDatabase
// without dialling PostgreSQL.
var newTimescaleSink = sink.NewTimescale

func (s *sinkFlags) register(cmd *cobra.Command) {
	flags := cmd.Flags()

	flags.StringVar(&s.webhookURL, "webhook-url", "",
		"POST batches of records as JSON to this HTTP(S) endpoint")
	flags.StringVar(&s.webhookSecret, "webhook-secret", "",
		"HMAC-SHA256 secret for X-Prism-Signature (default $"+webhookSecretEnvVar+"; also @/path/to/file or --webhook-secret-file)")
	flags.IntVar(&s.webhookBatch, "webhook-batch-size", 50,
		"records per webhook POST")
	flags.DurationVar(&s.webhookTimeout, "webhook-batch-timeout", 250*time.Millisecond,
		"POST a partial webhook batch after this long")
	flags.IntVar(&s.webhookConcurrency, "webhook-concurrency", 4,
		"concurrent webhook delivery workers")
	// Kept as a deprecated alias so existing command lines retain their
	// behaviour while the batching option has a precise name.
	flags.DurationVar(&s.webhookTimeout, "webhook-timeout", 250*time.Millisecond,
		"deprecated alias for --webhook-batch-timeout")
	if err := flags.MarkDeprecated("webhook-timeout", "use --webhook-batch-timeout instead"); err != nil {
		panic(err)
	}
	flags.IntVar(&s.webhookMaxRetry, "webhook-max-retries", 3,
		"retry a failed webhook delivery this many times (-1 disables retries)")
	flags.DurationVar(&s.webhookRequestTimeout, "webhook-request-timeout", 10*time.Second,
		"timeout for a single webhook HTTP request")
	flags.DurationVar(&s.webhookInitialBackoff, "webhook-initial-backoff", 100*time.Millisecond,
		"initial webhook retry backoff (doubles per attempt)")
	flags.DurationVar(&s.webhookMaxBackoff, "webhook-max-backoff", 5*time.Second,
		"maximum webhook retry backoff")

	flags.StringVar(&s.cloudURL, "cloud-url", "",
		"object store endpoint for archival uploads (default GCS: "+defaultGCSEndpoint+")")
	flags.StringVar(&s.cloudProvider, "cloud-provider", "s3",
		`object store provider: "s3" or "gcs"`)
	flags.StringVar(&s.cloudBucket, "cloud-bucket", "",
		"object store bucket for archival uploads")
	flags.StringVar(&s.cloudPrefix, "cloud-prefix", "prism",
		"key prefix for archived objects")
	flags.StringVar(&s.cloudRegion, "cloud-region", "",
		"S3 signing region (default from AWS SDK config or us-east-1)")
	flags.BoolVar(&s.cloudPathStyle, "cloud-path-style", true,
		"use path-style S3 addressing instead of virtual-hosted style")
	flags.IntVar(&s.cloudRecords, "cloud-batch-records", 1000,
		"archive a chunk after this many records")
	flags.IntVar(&s.cloudBytes, "cloud-batch-bytes", 8<<20,
		"archive a chunk before it exceeds this many bytes")
	flags.DurationVar(&s.cloudTimeout, "cloud-batch-timeout", 30*time.Second,
		"archive a partial chunk after this long (0 disables the timer)")
	flags.BoolVar(&s.cloudCompress, "cloud-compress", true,
		"gzip archived chunks and name them .ndjson.gz")

	flags.StringVar(&s.metricsAddr, "metrics-addr", "",
		"serve Prometheus metrics at /metrics on this address, e.g. 127.0.0.1:9090")

	flags.StringVar(&s.fileRotatePath, "sink-file-rotate", "",
		"also write records to this file, rotating on size or date boundaries")
	flags.Int64Var(&s.fileRotateMaxMB, "max-size-mb", 100,
		"rotate --sink-file-rotate before the active file exceeds this many megabytes (0 disables size rotation)")
	flags.IntVar(&s.fileRotateBackups, "max-backups", 5,
		"keep at most this many rotated --sink-file-rotate archives, oldest deleted first (0 keeps all)")
	flags.BoolVar(&s.fileRotateCompress, "sink-file-rotate-compress", true,
		"gzip rotated --sink-file-rotate archives in the background")

	flags.StringVar(&s.syslogAddress, "syslog-address", "",
		"send records to a syslog socket, e.g. unixgram:///dev/log, udp://host:514 or tcp+tls://host:6514 (redials after errors)")
	flags.StringVar(&s.syslogAddress, "sink-syslog", "",
		"alias for --syslog-address")
	flags.StringVar(&s.syslogFormat, "syslog-format", string(sink.SyslogRFC5424),
		`syslog message format: "rfc5424" or "journald"`)
	flags.StringVar(&s.syslogFacility, "syslog-facility", "local0",
		"syslog facility (local0..local7, user, daemon, ...)")
	flags.StringVar(&s.syslogAppName, "syslog-app", "prism",
		"syslog APP-NAME / SYSLOG_IDENTIFIER")
	flags.StringVar(&s.esURL, "sink-es-url", "", "Elasticsearch or OpenSearch endpoint for bulk ingestion")
	flags.StringVar(&s.esIndex, "sink-es-index", "stellar-events", "base Elasticsearch index; records roll over daily")
	flags.StringVar(&s.esUsername, "sink-es-username", "", "Elasticsearch basic-auth username")
	flags.StringVar(&s.esPassword, "sink-es-password", "", "Elasticsearch basic-auth password (default $PRISM_SINK_ES_PASSWORD; also @/path/to/file or --sink-es-password-file; prefer an API key)")
	flags.StringVar(&s.esAPIKey, "sink-es-api-key", "", "Elasticsearch API key (default $PRISM_SINK_ES_API_KEY, else $"+esAPIKeyEnvVar+"; also @/path/to/file or --sink-es-api-key-file)")
	flags.IntVar(&s.esBatchSize, "sink-es-batch-size", 100, "records per Elasticsearch bulk request")
	flags.DurationVar(&s.esFlushInterval, "sink-es-flush-interval", time.Second, "flush a partial Elasticsearch bulk request after this interval")
	flags.Int64Var(&s.esMaxResponseBytes, "sink-es-max-response-bytes", sink.DefaultElasticsearchMaxResponseBytes, "maximum Elasticsearch bulk response size in bytes")
	flags.StringVar(&s.natsURL, "sink-nats", "", "NATS server URL (default $PRISM_SINK_NATS; credentials can come from @/path/to/file or --sink-nats-file)")
	flags.StringVar(&s.natsURL, "sink-nats-url", "", "alias for --sink-nats")
	flags.StringVar(&s.natsSubject, "nats-subject", "stellar.events.{{.ContractID}}.{{.Topic0}}", "NATS subject template using .ContractID, .Topic0, .ID or .Ledger")
	flags.BoolVar(&s.natsJetStream, "nats-jetstream", false, "wait for JetStream publish acknowledgements")
	flags.StringVar(&s.zmqPubEndpoint, "sink-zmq-pub", "", "bind a ZeroMQ PUB socket here (tcp://127.0.0.1:5556 or ipc:///tmp/prism.ipc)")
	flags.StringVar(&s.zmqEndpoint, "sink-zmq", "", "deprecated alias for --sink-zmq-pub")
	flags.StringVar(&s.zmqTopic, "zmq-topic", "{{if .ContractID}}{{.ContractID}}{{else}}{{.ID}}{{end}}", "ZeroMQ multipart topic template using .ContractID, .Topic0, .ID or .Ledger")
	flags.StringVar(&s.auditFile, "sink-audit", "",
		"write a tamper-evident audit trail, chained with SHA-256 and signed at checkpoints, to this file")
	flags.StringVar(&s.auditKeyFile, "sink-audit-key", "",
		"Ed25519 private key signing the audit checkpoints (default <audit file>.key, created if absent)")
	flags.IntVar(&s.auditCheckpoint, "sink-audit-checkpoint", sink.DefaultAuditCheckpointRecords,
		"write a signed audit checkpoint every this many records (0 writes one after every record)")
	flags.StringVar(&s.parquetDir, "sink-parquet-dir", "", "write partitioned Parquet files under this directory")
	flags.StringVar(&s.parquetDir, "parquet-dir", "", "alias for --sink-parquet-dir")
	flags.StringVar(&s.parquetCodec, "parquet-codec", "snappy", "Parquet compression codec: snappy, zstd, gzip, or uncompressed")
	flags.Int64Var(&s.parquetRowGroupSize, "parquet-row-group-size", 128*1024*1024, "Parquet row group size in bytes (default: 128MB)")
	flags.Int64Var(&s.parquetMaxSizeMB, "parquet-max-mb", 0,
		"rotate a Parquet part file once its staged rows reach this many megabytes (0 bounds parts by row count only)")
	flags.StringVar(&s.amqpURL, "sink-amqp-url", "",
		"publish records to RabbitMQ at this AMQP 0-9-1 URL, in addition to the other outputs (default $PRISM_SINK_AMQP_URL; credentials can come from @/path/to/file or --sink-amqp-url-file)")
	flags.StringVar(&s.amqpQueue, "sink-amqp-queue", "stellar.events",
		"durable AMQP queue to declare and bind to the exchange")
	flags.StringVar(&s.amqpExchange, "sink-amqp-exchange", "stellar.events",
		"topic exchange to declare; routing keys are contract.<contract_id>.<event_type>")
	flags.BoolVar(&s.fanoutAsync, "sink-fanout-async", false,
		"give each extra sink its own buffered worker, so a slow destination cannot block the fast ones")
	flags.IntVar(&s.fanoutBuffer, "sink-fanout-buffer", sink.DefaultAsyncFanoutBuffer,
		"per-sink buffer for --sink-fanout-async")
	flags.StringVar(&s.fanoutOverflow, "sink-fanout-overflow", string(sink.OverflowBlock),
		`what --sink-fanout-async does when a sink buffer is full: "block", "drop" or "dlq"`)
	flags.StringVar(&s.fanoutDLQPath, "sink-fanout-dlq", "",
		"NDJSON file that receives overflowed records when --sink-fanout-overflow=dlq")
	flags.StringVar(&s.failurePolicy, "sink-failure-policy", string(sink.MultiSinkFailFast),
		`what to do when one of several outputs cannot take a record: "fail-fast" stops the stream, "best-effort" drops it for that output only, "dlq" writes it to --sink-failure-dlq`)
	flags.StringVar(&s.failureDLQPath, "sink-failure-dlq", "",
		"file that receives a dead letter entry for each record an output could not take when --sink-failure-policy=dlq; replay it with prism dlq replay")
	flags.IntVar(&s.breakerThreshold, "sink-breaker-threshold", sink.DefaultBreakerThreshold,
		"consecutive failed deliveries that open an output's circuit breaker; a negative value disables the breaker")
	flags.DurationVar(&s.breakerCooldown, "sink-breaker-cooldown", sink.DefaultBreakerCooldown,
		"how long an open circuit breaker rejects deliveries before it lets one probe through")
	flags.StringVar(&s.clickhouseAddr, "clickhouse-addr", "", "ClickHouse native TCP endpoint (host:port, default port 9000)")
	flags.StringVar(&s.clickhouseDB, "clickhouse-db", "default", "ClickHouse database name")
	flags.StringVar(&s.clickhouseUser, "clickhouse-user", "default", "ClickHouse user")
	flags.StringVar(&s.clickhousePassword, "clickhouse-password", "", "ClickHouse password (default $PRISM_CLICKHOUSE_PASSWORD; also @/path/to/file or --clickhouse-password-file)")
	flags.IntVar(&s.clickhouseBatchSize, "clickhouse-batch-size", 5000, "ClickHouse bulk insert batch size")
	flags.BoolVar(&s.clickhouseTLS, "clickhouse-tls", false, "Use TLS for the ClickHouse native connection (or prefix --clickhouse-addr with tls://)")
	flags.StringVar(&s.clickhouseTLSCA, "clickhouse-tls-ca", "", "PEM CA bundle used to verify the ClickHouse TLS certificate")
	flags.StringVar(&s.clickhouseTLSCert, "clickhouse-tls-cert", "", "PEM client certificate for ClickHouse mTLS")
	flags.StringVar(&s.clickhouseTLSKey, "clickhouse-tls-key", "", "PEM client key for ClickHouse mTLS (requires --clickhouse-tls-cert)")
	flags.StringVar(&s.clickhouseTLSServerName, "clickhouse-tls-server-name", "", "Override the SNI/verification host name for ClickHouse TLS")
	flags.BoolVar(&s.clickhouseTLSInsecure, "clickhouse-tls-insecure-skip-verify", false, "Skip ClickHouse TLS certificate verification (testing only)")
	flags.StringVar(&s.sqsQueue, "sink-sqs-queue", "", "AWS SQS queue URL")
	flags.StringVar(&s.snsTopic, "sink-sns-topic", "", "AWS SNS topic ARN")
	flags.StringVar(&s.awsRegion, "sink-region", "", "AWS region (uses SDK defaults when empty)")
	flags.IntVar(&s.awsBatchSize, "sink-aws-batch-size", sink.AWSBatchLimit, "records per SNS/SQS batch API call (1-10)")
	flags.DurationVar(&s.awsFlushInterval, "sink-aws-flush-interval", 250*time.Millisecond, "flush a partial SNS/SQS batch after this interval (0 disables the timer)")
	flags.StringVar(&s.kinesisStream, "sink-kinesis-stream", "", "Amazon Kinesis Data Stream name or ARN")
	flags.StringVar(&s.kinesisPartitionBy, "sink-kinesis-partition-by", string(sink.PartitionContract), `Kinesis PartitionKey strategy: "contract", "tx", or "record"`)
	flags.StringVar(&s.kinesisEndpoint, "sink-kinesis-endpoint", "", "override Amazon Kinesis endpoint URL")
	flags.IntVar(&s.kinesisBatchSize, "sink-kinesis-batch-size", sink.KinesisBatchLimit, "records per Kinesis PutRecords API call (1-500)")
	flags.DurationVar(&s.kinesisFlushInterval, "sink-kinesis-flush-interval", 250*time.Millisecond, "flush a partial Kinesis batch after this interval (0 disables the timer)")
	flags.IntVar(&s.kinesisMaxRetries, "sink-kinesis-max-retries", 3, "max retries for per-record Kinesis PutRecords partial failures")
	flags.StringVar(&s.redisURL, "sink-redis-url", "", "Redis URL for Redis Streams output (redis:// or rediss://)")
	flags.StringVar(&s.redisStream, "sink-redis-stream", "", "Redis Stream key for XADD output (requires --sink-redis-url)")
	flags.Int64Var(&s.redisMaxLen, "sink-redis-maxlen", 0, "approximate MAXLEN ~ cap for --sink-redis-stream (0 disables trimming)")
	flags.BoolVar(&s.redisAutoID, "sink-redis-auto-id", false, "let Redis assign * stream IDs instead of idempotent IDs derived from record ID")
	flags.IntVar(&s.redisBatchSize, "sink-redis-batch-size", 100, "records per pipelined Redis XADD batch")
	flags.DurationVar(&s.redisFlushInterval, "sink-redis-flush-interval", 250*time.Millisecond, "flush a partial Redis Streams batch after this interval (0 disables the timer)")
	flags.StringVar(&s.pubsubTopic, "sink-pubsub-topic", "", "Google Pub/Sub topic as projects/PROJECT/topics/TOPIC")
	flags.StringVar(&s.pubsubOrdering, "pubsub-ordering", string(sink.PubSubOrderingContract), "Pub/Sub message ordering key mode: contract or none")
	flags.StringVar(&s.timescaleDSN, "timescale-dsn", "",
		"PostgreSQL/TimescaleDB DSN for row ingestion (default $"+timescaleDSNEnvVar+"; also @/path/to/file or --timescale-dsn-file)")
	flags.StringVar(&s.timescaleTable, "timescale-table", sink.DefaultTimescaleTable,
		"PostgreSQL/TimescaleDB destination table (optionally schema.table)")
	flags.IntVar(&s.timescaleBatchSize, "timescale-batch-size", sink.DefaultTimescaleBatchSize,
		"rows per TimescaleDB COPY transaction")
	flags.DurationVar(&s.timescaleFlushInterval, "timescale-flush-interval", sink.DefaultTimescaleFlushInterval,
		"flush a partial TimescaleDB batch after this interval")
	flags.BoolVar(&s.timescaleTransactional, "timescale-transactional-cursor", false,
		"commit each TimescaleDB page and its stream cursor in one transaction (opt-in)")
	flags.StringVar(&s.timescaleCursorTable, "timescale-cursor-table", stream.DefaultPGCursorTable,
		"table holding transactional TimescaleDB cursor rows")
	flags.StringVar(&s.timescaleCursorKey, "timescale-cursor-key", "",
		"cursor key for transactional TimescaleDB state (default the stream state key)")
	flags.StringVar(&s.sqlitePath, "sink-sqlite", "",
		"also write records to this embedded SQLite database (pure Go, no CGO)")
	flags.StringVar(&s.sqliteTable, "sink-sqlite-table", sink.DefaultSQLiteTable,
		"SQLite destination table")
	flags.IntVar(&s.sqliteBatchSize, "sink-sqlite-batch-size", sink.DefaultSQLiteBatchSize,
		"records per SQLite write transaction")
	flags.DurationVar(&s.sqliteFlushInterval, "sink-sqlite-flush-interval", sink.DefaultSQLiteFlushInterval,
		"flush a partial SQLite batch after this interval")
	flags.DurationVar(&s.sqliteFlushTimeout, "sink-sqlite-flush-timeout", sink.DefaultSQLiteFlushTimeout,
		"timeout for one SQLite write transaction")
	flags.DurationVar(&s.sqliteRetentionMaxAge, "sink-sqlite-retention-max-age", 0,
		"delete SQLite records older than this duration (0 keeps all)")
	flags.Int64Var(&s.sqliteRetentionRecords, "sink-sqlite-retention-max-records", 0,
		"keep at most this many newest SQLite records (0 keeps all)")
	flags.StringVar(&s.azureEventHubName, "sink-azure-event-hub", "",
		"Azure Event Hub name to publish records to")
	flags.StringVar(&s.azureNamespace, "sink-azure-namespace", "",
		"Azure Service Bus/Event Hubs namespace, e.g. myns.servicebus.windows.net")
	flags.StringVar(&s.azureConnectionString, "sink-azure-connection-string", "",
		"Azure SAS connection string (default $"+azureConnStringEnvVar+"; prefer --sink-azure-connection-string-file, @/path or env)")
	flags.StringVar(&s.azureTenantID, "sink-azure-tenant-id", "", "Entra ID tenant ID for service principal authentication")
	flags.StringVar(&s.azureClientID, "sink-azure-client-id", "", "Entra ID client ID for service principal authentication")
	flags.StringVar(&s.azureClientSecret, "sink-azure-client-secret", "",
		"Entra ID client secret (default $"+azureClientSecretEnvVar+"; prefer a file/env secret)")
	flags.BoolVar(&s.azureManagedIdentity, "sink-azure-managed-identity", false,
		"authenticate with an Azure managed identity instead of the default credential chain")
	flags.StringVar(&s.azureManagedIdentityID, "sink-azure-managed-identity-client-id", "",
		"client ID of a user-assigned Azure managed identity")
	flags.IntVar(&s.azureEventHubBatchSize, "sink-azure-event-hub-batch-size", sink.DefaultAzureBatchSize,
		"maximum records per Azure Event Hubs batch")
	flags.DurationVar(&s.azureEventHubTimeout, "sink-azure-event-hub-timeout", sink.DefaultAzureTimeout,
		"timeout for one Azure Event Hubs send attempt")
	flags.IntVar(&s.azureEventHubMaxRetries, "sink-azure-event-hub-max-retries", sink.DefaultAzureMaxRetries,
		"retries for transient Azure Event Hubs failures")
	flags.DurationVar(&s.azureEventHubBackoff, "sink-azure-event-hub-initial-backoff", sink.DefaultAzureInitialBackoff,
		"initial Azure Event Hubs retry backoff")
	flags.DurationVar(&s.azureEventHubMaxBackoff, "sink-azure-event-hub-max-backoff", sink.DefaultAzureMaxBackoff,
		"maximum Azure Event Hubs retry backoff")
	flags.StringVar(&s.azureServiceBusQueue, "sink-azure-servicebus-queue", "",
		"Azure Service Bus queue name to publish records to")
	flags.StringVar(&s.azureServiceBusTopic, "sink-azure-servicebus-topic", "",
		"Azure Service Bus topic name to publish records to")
	flags.IntVar(&s.azureServiceBusBatchSize, "sink-azure-servicebus-batch-size", sink.DefaultAzureBatchSize,
		"maximum records per Azure Service Bus batch")
	flags.DurationVar(&s.azureServiceBusTimeout, "sink-azure-servicebus-timeout", sink.DefaultAzureTimeout,
		"timeout for one Azure Service Bus send attempt")
	flags.IntVar(&s.azureServiceBusRetries, "sink-azure-servicebus-max-retries", sink.DefaultAzureMaxRetries,
		"retries for transient Azure Service Bus failures")
	flags.DurationVar(&s.azureServiceBusBackoff, "sink-azure-servicebus-initial-backoff", sink.DefaultAzureInitialBackoff,
		"initial Azure Service Bus retry backoff")
	flags.DurationVar(&s.azureServiceBusMaxBackoff, "sink-azure-servicebus-max-backoff", sink.DefaultAzureMaxBackoff,
		"maximum Azure Service Bus retry backoff")
	flags.DurationVar(&s.azureFlushInterval, "sink-azure-flush-interval", 250*time.Millisecond,
		"flush a partial Azure Event Hubs/Service Bus batch after this interval (0 disables the timer)")
	flags.StringArrayVar(&s.alertRules, "alert-rule", nil,
		"alert rule as 'name=...,severity=...,expr=...' (repeatable; optional description=...)")
	flags.StringVar(&s.alertTelegramToken, "alert-telegram-token", "",
		"Telegram Bot API token for alert dispatch (default $"+alertTelegramTokenEnvVar+"; also @/path/to/file or --alert-telegram-token-file)")
	flags.StringVar(&s.alertTelegramChatID, "alert-telegram-chat-id", "",
		"Telegram chat or channel ID for alert dispatch")
	flags.StringVar(&s.alertTelegramEndpoint, "alert-telegram-endpoint", "",
		"override Telegram Bot API endpoint URL (default https://api.telegram.org/bot<token>/sendMessage)")
	flags.StringVar(&s.alertPagerDutyRoutingKey, "alert-pagerduty-routing-key", "",
		"PagerDuty Events API v2 routing key for alert dispatch (default $"+alertPagerDutyKeyEnvVar+"; also @/path/to/file or --alert-pagerduty-routing-key-file)")
	flags.StringVar(&s.alertPagerDutyEndpoint, "alert-pagerduty-endpoint", "",
		"override PagerDuty Events API v2 endpoint URL (default https://events.pagerduty.com/v2/enqueue)")

	flags.StringVar(&s.execCommand, "sink-exec", "",
		"also pipe records as NDJSON to this program's stdin; it is run directly, never through a shell (see docs/sinks/exec.md)")
	flags.StringArrayVar(&s.execArgs, "sink-exec-arg", nil,
		"argument for --sink-exec, passed verbatim with no splitting or expansion (repeatable, in order)")
	flags.StringArrayVar(&s.execEnv, "sink-exec-env", nil,
		"KEY=VALUE to set in --sink-exec's environment, or a bare KEY to pass that variable through from prism's (repeatable)")
	flags.BoolVar(&s.execInheritEnv, "sink-exec-inherit-env", false,
		"pass prism's whole environment to --sink-exec (by default it gets only PATH, HOME, locale and temp-directory variables)")
	flags.StringVar(&s.execDir, "sink-exec-dir", "",
		"working directory for --sink-exec (default prism's)")
	flags.BoolVar(&s.execAck, "sink-exec-ack", false,
		"wait for --sink-exec to write one line to its stdout per record before counting the record delivered")
	flags.StringVar(&s.execRestart, "sink-exec-restart", string(sink.ExecRestartOnFailure),
		`when to restart --sink-exec after it exits or stalls: "never", "on-failure" or "always"`)
	flags.IntVar(&s.execMaxRestarts, "sink-exec-max-restarts", sink.DefaultExecMaxRestarts,
		"consecutive --sink-exec restarts before the stream stops (-1 restarts without limit)")
	flags.DurationVar(&s.execBackoff, "sink-exec-backoff", sink.DefaultExecInitialBackoff,
		"wait before the first --sink-exec restart; doubles for each consecutive restart")
	flags.DurationVar(&s.execMaxBackoff, "sink-exec-max-backoff", sink.DefaultExecMaxBackoff,
		"longest wait between --sink-exec restarts")
	flags.DurationVar(&s.execTimeout, "sink-exec-timeout", sink.DefaultExecWriteTimeout,
		"how long a record may wait for --sink-exec to read it (or acknowledge it with --sink-exec-ack) before the command counts as stuck (0 waits indefinitely)")
	flags.DurationVar(&s.execShutdownTimeout, "sink-exec-shutdown-timeout", sink.DefaultExecShutdownTimeout,
		"how long --sink-exec may take to exit after end of input before it is killed")

	registerSecretFlags(cmd)
	registerFlagCompletion(cmd, "sink-exec-restart",
		string(sink.ExecRestartNever), string(sink.ExecRestartOnFailure), string(sink.ExecRestartAlways))
	registerFlagCompletion(cmd, "cloud-provider", "s3", "gcs")
	registerFlagCompletion(cmd, "parquet-codec", "snappy", "zstd", "gzip", "uncompressed")
	registerFlagCompletion(cmd, "pubsub-ordering", string(sink.PubSubOrderingContract), string(sink.PubSubOrderingNone))
	registerFlagCompletion(cmd, "sink-kinesis-partition-by", string(sink.PartitionContract), string(sink.PartitionTx), string(sink.PartitionRecord))
	registerFlagCompletion(cmd, "syslog-format", string(sink.SyslogRFC5424), string(sink.SyslogJournald))
	registerFlagCompletion(cmd, "syslog-facility",
		"local0", "local1", "local2", "local3", "local4", "local5", "local6", "local7",
		"user", "daemon", "auth", "authpriv", "cron")
}

// defaultGCSEndpoint mirrors the sink package's default without exporting it
// only for help text.
const defaultGCSEndpoint = "https://storage.googleapis.com"

func (s *sinkFlags) validate(cmd *cobra.Command) error {
	if s.webhookSecret != "" && s.webhookURL == "" {
		return fmt.Errorf("--webhook-secret requires --webhook-url")
	}
	if s.webhookBatch < 0 {
		return fmt.Errorf("--webhook-batch-size must not be negative")
	}
	if s.webhookTimeout < 0 {
		return fmt.Errorf("--webhook-batch-timeout must not be negative")
	}
	if s.webhookConcurrency < 0 {
		return fmt.Errorf("--webhook-concurrency must not be negative")
	}
	if s.webhookMaxRetry < -1 {
		return fmt.Errorf("--webhook-max-retries must be -1 or greater")
	}
	if s.webhookRequestTimeout < 0 {
		return fmt.Errorf("--webhook-request-timeout must not be negative")
	}
	if s.webhookInitialBackoff < 0 {
		return fmt.Errorf("--webhook-initial-backoff must not be negative")
	}
	if s.webhookMaxBackoff < 0 {
		return fmt.Errorf("--webhook-max-backoff must not be negative")
	}
	if s.webhookMaxBackoff > 0 && s.webhookInitialBackoff > s.webhookMaxBackoff {
		return fmt.Errorf("--webhook-initial-backoff must not exceed --webhook-max-backoff")
	}

	cloudEnabled := s.cloudURL != "" || s.cloudBucket != ""
	if cloudEnabled {
		if s.cloudBucket == "" {
			return fmt.Errorf("--cloud-url requires --cloud-bucket")
		}
		provider := strings.ToLower(s.cloudProvider)
		if provider != "s3" && provider != "gcs" {
			return fmt.Errorf(`invalid --cloud-provider %q: want "s3" or "gcs"`, s.cloudProvider)
		}
		if provider == "s3" && s.cloudURL == "" {
			return fmt.Errorf("--cloud-provider s3 requires --cloud-url")
		}
		if s.cloudRecords <= 0 {
			return fmt.Errorf("--cloud-batch-records must be greater than zero")
		}
		if s.cloudBytes <= 0 {
			return fmt.Errorf("--cloud-batch-bytes must be greater than zero")
		}
		if s.cloudTimeout < 0 {
			return fmt.Errorf("--cloud-batch-timeout must not be negative")
		}
	} else if s.cloudProvider != "s3" && s.cloudProvider != "" {
		return fmt.Errorf("--cloud-provider requires --cloud-bucket")
	}

	if s.syslogAddress != "" {
		format := sink.SyslogFormat(strings.ToLower(s.syslogFormat))
		if format != sink.SyslogRFC5424 && format != sink.SyslogJournald {
			return fmt.Errorf(`invalid --syslog-format %q: want "rfc5424" or "journald"`, s.syslogFormat)
		}
		if _, err := sink.ParseSyslogFacility(s.syslogFacility); err != nil {
			return err
		}
	}
	if s.esURL == "" && (s.esUsername != "" || s.esPassword != "" || s.esAPIKey != "") {
		return fmt.Errorf("elasticsearch credentials require --sink-es-url")
	}
	if s.esURL != "" && s.esBatchSize <= 0 {
		return fmt.Errorf("--sink-es-batch-size must be greater than zero")
	}
	if s.esFlushInterval < 0 {
		return fmt.Errorf("--sink-es-flush-interval must not be negative")
	}
	if s.natsURL == "" && s.natsJetStream {
		return fmt.Errorf("--nats-jetstream requires --sink-nats")
	}
	zmqEndpoint := s.zmqPubEndpoint
	if zmqEndpoint == "" {
		zmqEndpoint = s.zmqEndpoint
	}
	if zmqEndpoint != "" {
		if !strings.HasPrefix(zmqEndpoint, "tcp://") && !strings.HasPrefix(zmqEndpoint, "ipc://") && !strings.HasPrefix(zmqEndpoint, "inproc://") {
			return fmt.Errorf("invalid ZeroMQ endpoint %q: want tcp://, ipc:// or inproc://", zmqEndpoint)
		}
	}
	if (s.awsBatchSize != 0 && (s.awsBatchSize < 1 || s.awsBatchSize > sink.AWSBatchLimit)) ||
		(cmd != nil && cmd.Flags().Changed("sink-aws-batch-size") && (s.awsBatchSize < 1 || s.awsBatchSize > sink.AWSBatchLimit)) {
		return fmt.Errorf("--sink-aws-batch-size must be between 1 and %d", sink.AWSBatchLimit)
	}
	if s.awsFlushInterval < 0 {
		return fmt.Errorf("--sink-aws-flush-interval must not be negative")
	}
	if s.kinesisStream != "" {
		if _, err := sink.ParseKafkaPartition(s.kinesisPartitionBy); err != nil {
			return fmt.Errorf("--sink-kinesis-partition-by: %w", err)
		}
	}
	if (s.kinesisBatchSize != 0 && (s.kinesisBatchSize < 1 || s.kinesisBatchSize > sink.KinesisBatchLimit)) ||
		(cmd != nil && cmd.Flags().Changed("sink-kinesis-batch-size") && (s.kinesisBatchSize < 1 || s.kinesisBatchSize > sink.KinesisBatchLimit)) {
		return fmt.Errorf("--sink-kinesis-batch-size must be between 1 and %d", sink.KinesisBatchLimit)
	}
	if s.kinesisFlushInterval < 0 {
		return fmt.Errorf("--sink-kinesis-flush-interval must not be negative")
	}
	if s.kinesisMaxRetries < 0 {
		return fmt.Errorf("--sink-kinesis-max-retries must not be negative")
	}
	if s.redisURL != "" || s.redisStream != "" {
		if strings.TrimSpace(s.redisURL) == "" {
			return fmt.Errorf("--sink-redis-stream requires --sink-redis-url")
		}
		if strings.TrimSpace(s.redisStream) == "" {
			return fmt.Errorf("--sink-redis-url requires --sink-redis-stream")
		}
	}
	if s.redisMaxLen < 0 {
		return fmt.Errorf("--sink-redis-maxlen must not be negative")
	}
	if s.redisBatchSize < 1 && (s.redisURL != "" || (cmd != nil && cmd.Flags().Changed("sink-redis-batch-size"))) {
		return fmt.Errorf("--sink-redis-batch-size must be greater than zero")
	}
	if s.redisFlushInterval < 0 {
		return fmt.Errorf("--sink-redis-flush-interval must not be negative")
	}
	if s.parquetDir != "" && strings.TrimSpace(s.parquetDir) == "" {
		return fmt.Errorf("--sink-parquet-dir must not be blank")
	}
	if s.parquetCodec != "" {
		c := strings.ToLower(s.parquetCodec)
		if c != "snappy" && c != "zstd" && c != "gzip" && c != "uncompressed" {
			return fmt.Errorf("invalid --parquet-codec %q: want snappy, zstd, gzip, or uncompressed", s.parquetCodec)
		}
	}
	if s.parquetRowGroupSize < 0 {
		return fmt.Errorf("--parquet-row-group-size must not be negative")
	}
	if s.parquetMaxSizeMB < 0 {
		return fmt.Errorf("--parquet-max-mb must not be negative")
	}
	if s.amqpURL != "" {
		if strings.TrimSpace(s.amqpQueue) == "" {
			return fmt.Errorf("--sink-amqp-url requires a non-empty --sink-amqp-queue")
		}
		if strings.TrimSpace(s.amqpExchange) == "" {
			return fmt.Errorf("--sink-amqp-url requires a non-empty --sink-amqp-exchange")
		}
	}
	if s.fanoutAsync && s.fanoutBuffer <= 0 {
		return fmt.Errorf("--sink-fanout-buffer must be greater than zero")
	}
	overflow := sink.OverflowPolicy(s.fanoutOverflow)
	if overflow == "" {
		// The zero value comes from programmatic construction, not the flag
		// default, and means the same safe backpressure policy.
		overflow = sink.OverflowBlock
	}
	switch overflow {
	case sink.OverflowBlock, sink.OverflowDrop, sink.OverflowDLQ:
	default:
		return fmt.Errorf(`invalid --sink-fanout-overflow %q: want "block", "drop" or "dlq"`, s.fanoutOverflow)
	}
	if overflow == sink.OverflowDLQ && s.fanoutDLQPath == "" {
		return fmt.Errorf("--sink-fanout-overflow=dlq requires --sink-fanout-dlq")
	}
	switch sink.MultiSinkPolicy(s.failurePolicy) {
	case "", sink.MultiSinkFailFast, sink.MultiSinkAbortAll, sink.MultiSinkBestEffort:
	case sink.MultiSinkDLQ, sink.MultiSinkContinueAndDLQ:
		if s.failureDLQPath == "" {
			return fmt.Errorf("--sink-failure-policy=dlq requires --sink-failure-dlq")
		}
	default:
		return fmt.Errorf(`invalid --sink-failure-policy %q: want "fail-fast", "best-effort" or "dlq"`, s.failurePolicy)
	}
	// Zero means "the default" to sink.NewMultiSink, which is what a
	// sinkFlags built in code without these fields gets. Typed on the
	// command line, 0 more likely means "off", so it is refused with a hint.
	if s.breakerThreshold == 0 && flagChanged(cmd, "sink-breaker-threshold") {
		return fmt.Errorf("--sink-breaker-threshold must not be zero; use a negative value to disable the breaker")
	}
	if s.breakerCooldown < 0 || (s.breakerCooldown == 0 && flagChanged(cmd, "sink-breaker-cooldown")) {
		return fmt.Errorf("--sink-breaker-cooldown must be greater than zero")
	}
	if s.clickhouseAddr != "" && s.clickhouseBatchSize <= 0 {
		return fmt.Errorf("--clickhouse-batch-size must be greater than zero")
	}
	if s.pubsubOrdering != "" {
		switch sink.PubSubOrdering(strings.ToLower(strings.TrimSpace(s.pubsubOrdering))) {
		case sink.PubSubOrderingContract, sink.PubSubOrderingNone:
		default:
			return fmt.Errorf(`invalid --pubsub-ordering %q: want "contract" or "none"`, s.pubsubOrdering)
		}
	}
	if s.timescaleBatchSize < 0 {
		return fmt.Errorf("--timescale-batch-size must not be negative")
	}
	if s.timescaleFlushInterval < 0 {
		return fmt.Errorf("--timescale-flush-interval must not be negative")
	}
	if s.timescaleTransactional && s.resolvedTimescaleDSN() == "" {
		return fmt.Errorf("--timescale-transactional-cursor requires --timescale-dsn")
	}
	if s.timescaleTransactional && s.fanoutAsync {
		return fmt.Errorf("--timescale-transactional-cursor cannot be combined with --sink-fanout-async")
	}
	if !s.timescaleTransactional && cmd != nil {
		if cmd.Flags().Changed("timescale-cursor-table") {
			return fmt.Errorf("--timescale-cursor-table requires --timescale-transactional-cursor")
		}
		if cmd.Flags().Changed("timescale-cursor-key") {
			return fmt.Errorf("--timescale-cursor-key requires --timescale-transactional-cursor")
		}
	}
	if s.resolvedTimescaleDSN() == "" && cmd != nil {
		if cmd.Flags().Changed("timescale-table") {
			return fmt.Errorf("--timescale-table requires --timescale-dsn")
		}
		if cmd.Flags().Changed("timescale-batch-size") {
			return fmt.Errorf("--timescale-batch-size requires --timescale-dsn")
		}
		if cmd.Flags().Changed("timescale-flush-interval") {
			return fmt.Errorf("--timescale-flush-interval requires --timescale-dsn")
		}
	}
	if s.sqlitePath != "" && strings.TrimSpace(s.sqlitePath) == "" {
		return fmt.Errorf("--sink-sqlite must not be blank")
	}
	if s.sqliteBatchSize < 0 {
		return fmt.Errorf("--sink-sqlite-batch-size must not be negative")
	}
	if s.sqliteFlushInterval < 0 {
		return fmt.Errorf("--sink-sqlite-flush-interval must not be negative")
	}
	if s.sqliteFlushTimeout < 0 {
		return fmt.Errorf("--sink-sqlite-flush-timeout must not be negative")
	}
	if s.sqliteRetentionMaxAge < 0 {
		return fmt.Errorf("--sink-sqlite-retention-max-age must not be negative")
	}
	if s.sqliteRetentionRecords < 0 {
		return fmt.Errorf("--sink-sqlite-retention-max-records must not be negative")
	}
	if s.azureFlushInterval < 0 {
		return fmt.Errorf("--sink-azure-flush-interval must not be negative")
	}
	if s.azureEventHubBatchSize < 0 || s.azureServiceBusBatchSize < 0 {
		return fmt.Errorf("--sink-azure-event-hub-batch-size and --sink-azure-servicebus-batch-size must not be negative")
	}
	if s.azureEventHubTimeout < 0 || s.azureServiceBusTimeout < 0 {
		return fmt.Errorf("--sink-azure-event-hub-timeout and --sink-azure-servicebus-timeout must not be negative")
	}
	if s.azureEventHubMaxRetries < 0 || s.azureServiceBusRetries < 0 {
		return fmt.Errorf("--sink-azure-event-hub-max-retries and --sink-azure-servicebus-max-retries must not be negative")
	}
	if s.azureEventHubBackoff < 0 || s.azureEventHubMaxBackoff < 0 || s.azureServiceBusBackoff < 0 || s.azureServiceBusMaxBackoff < 0 {
		return fmt.Errorf("--sink-azure-*-backoff values must not be negative")
	}
	if s.azureManagedIdentityID != "" && !s.azureManagedIdentity {
		return fmt.Errorf("--sink-azure-managed-identity-client-id requires --sink-azure-managed-identity")
	}
	azureDest := s.azureEventHubName != "" || s.azureServiceBusQueue != "" || s.azureServiceBusTopic != ""
	azureAuth := s.resolvedAzureConnectionString() != "" || s.azureNamespace != "" || s.azureTenantID != "" ||
		s.azureClientID != "" || s.resolvedAzureClientSecret() != "" || s.azureManagedIdentity
	if azureAuth && !azureDest {
		return fmt.Errorf("Azure authentication options require --sink-azure-event-hub, --sink-azure-servicebus-queue or --sink-azure-servicebus-topic")
	}
	if azureDest && s.resolvedAzureConnectionString() == "" && strings.TrimSpace(s.azureNamespace) == "" {
		return fmt.Errorf("Azure sinks need --sink-azure-namespace or --sink-azure-connection-string")
	}
	if err := s.validateAlerts(); err != nil {
		return err
	}
	if s.fileRotatePath == "" {
		if s.fileRotateMaxMB < 0 || s.fileRotateBackups < 0 {
			return fmt.Errorf("--max-size-mb and --max-backups must not be negative")
		}
		if cmd != nil && (cmd.Flags().Changed("max-size-mb") || cmd.Flags().Changed("max-backups")) {
			return fmt.Errorf("--max-size-mb and --max-backups require --sink-file-rotate")
		}
	} else {
		if s.fileRotateMaxMB < 0 {
			return fmt.Errorf("--max-size-mb must not be negative")
		}
		if s.fileRotateBackups < 0 {
			return fmt.Errorf("--max-backups must not be negative")
		}
	}
	if err := s.validateExec(cmd); err != nil {
		return err
	}
	return s.validateAudit(cmd)
}

// validateExec checks the --sink-exec options, so a bad combination fails
// before any command is started or RPC call made.
func (s *sinkFlags) validateExec(cmd *cobra.Command) error {
	if s.execCommand == "" {
		for _, name := range execFlagNames {
			if flagChanged(cmd, name) {
				return fmt.Errorf("--%s requires --sink-exec", name)
			}
		}
		return nil
	}
	if strings.TrimSpace(s.execCommand) == "" {
		return fmt.Errorf("--sink-exec must not be blank")
	}
	switch sink.ExecRestartPolicy(s.execRestart) {
	case "", sink.ExecRestartNever, sink.ExecRestartOnFailure, sink.ExecRestartAlways:
	default:
		return fmt.Errorf(`invalid --sink-exec-restart %q: want "never", "on-failure" or "always"`, s.execRestart)
	}
	if s.execMaxRestarts == 0 || s.execMaxRestarts < -1 {
		return fmt.Errorf("--sink-exec-max-restarts must be -1 or at least 1; use --sink-exec-restart never to disable restarts")
	}
	if s.execBackoff <= 0 || s.execMaxBackoff <= 0 {
		return fmt.Errorf("--sink-exec-backoff and --sink-exec-max-backoff must be greater than zero")
	}
	if s.execMaxBackoff < s.execBackoff {
		return fmt.Errorf("--sink-exec-max-backoff must not be less than --sink-exec-backoff")
	}
	if s.execTimeout < 0 {
		return fmt.Errorf("--sink-exec-timeout must not be negative")
	}
	if s.execShutdownTimeout <= 0 {
		return fmt.Errorf("--sink-exec-shutdown-timeout must be greater than zero")
	}
	return nil
}

// execOptions translates the flags into sink.ExecOptions. On the command
// line a zero --sink-exec-timeout means "wait indefinitely", which the
// library spells as a negative timeout.
func (s *sinkFlags) execOptions(decode bool) sink.ExecOptions {
	timeout := s.execTimeout
	if timeout == 0 {
		timeout = -1
	}
	return sink.ExecOptions{
		Command:         s.execCommand,
		Args:            s.execArgs,
		Env:             s.execEnv,
		InheritEnv:      s.execInheritEnv,
		Dir:             s.execDir,
		Decode:          decode,
		Ack:             s.execAck,
		WriteTimeout:    timeout,
		ShutdownTimeout: s.execShutdownTimeout,
		Restart:         sink.ExecRestartPolicy(s.execRestart),
		MaxRestarts:     s.execMaxRestarts,
		InitialBackoff:  s.execBackoff,
		MaxBackoff:      s.execMaxBackoff,
		OnRestart: func(attempt int, cause error) {
			fmt.Fprintf(os.Stderr, "prism: restarting --sink-exec (attempt %d): %v\n", attempt, cause)
		},
	}
}

// validateAudit checks the audit trail options.
//
// The flags only mean something when there is a trail to write, so they are
// rejected on their own rather than being silently ignored.
func (s *sinkFlags) validateAudit(cmd *cobra.Command) error {
	if s.auditFile == "" {
		if s.auditKeyFile != "" {
			return fmt.Errorf("--sink-audit-key requires --sink-audit")
		}
		if cmd != nil && cmd.Flags().Changed("sink-audit-checkpoint") {
			return fmt.Errorf("--sink-audit-checkpoint requires --sink-audit")
		}
		return nil
	}
	if s.auditCheckpoint < 0 {
		return fmt.Errorf("--sink-audit-checkpoint must not be negative")
	}
	return nil
}

// addTo wraps base with the extra sinks the flags enable.
//
// A fanout is used only when there is somewhere else to write: the common path
// stays exactly the sink it was before these flags existed. On a construction
// failure every sink already opened is closed, so a bad flag cannot leak a
// metrics listener or a socket.
func (s *sinkFlags) addTo(base stream.Sink, decode bool, onAsyncError func(error)) (out stream.Sink, err error) {
	sinks := []stream.Sink{base}
	s.constructedSinks = nil

	closeConstructed := func() {
		for _, closer := range s.constructedSinks {
			_ = closer.Close()
		}
		s.constructedSinks = nil
	}
	defer func() {
		if err != nil {
			closeConstructed()
			s.metrics = nil
		}
	}()

	observeError := func(err error) {
		if s.metrics != nil {
			s.metrics.RecordError("sink")
		}
		if s.otelMetrics != nil {
			s.otelMetrics.RecordError("sink")
		}
		if onAsyncError != nil {
			onAsyncError(err)
		}
	}

	if s.metricsAddr != "" {
		metrics, metricsErr := sink.NewPrometheus(sink.PrometheusOptions{ListenAddr: s.metricsAddr})
		if metricsErr != nil {
			return nil, metricsErr
		}
		s.metrics = metrics
		s.constructedSinks = append(s.constructedSinks, metrics)
		// Metrics first so they observe every record even when a later sink
		// fails the fanout.
		sinks = append(sinks, metrics)
	}

	if s.auditFile != "" {
		audit, auditErr := sink.NewAuditSink(sink.AuditOptions{
			Path:              s.auditFile,
			KeyPath:           s.auditKeyFile,
			CheckpointRecords: s.auditCheckpoint,
			Decode:            decode,
		})
		if auditErr != nil {
			return nil, auditErr
		}
		s.constructedSinks = append(s.constructedSinks, audit)
		// The trail is written before anything that can fail on the
		// network, so a record that was delivered is always a record the
		// audit trail saw.
		sinks = append(sinks, audit)
	}

	if s.fileRotatePath != "" {
		rotate, rotateErr := sink.NewRollingFileSink(s.fileRotatePath, func(w io.Writer) stream.Sink {
			return sink.NewNDJSON(w, decode)
		}, sink.RollingFileSinkOptions{
			MaxSizeMB:  s.fileRotateMaxMB,
			MaxBackups: s.fileRotateBackups,
			Compress:   s.fileRotateCompress,
		})
		if rotateErr != nil {
			return nil, rotateErr
		}
		s.constructedSinks = append(s.constructedSinks, rotate)
		sinks = append(sinks, rotate)
	}

	if s.webhookURL != "" {
		secret := s.webhookSecret
		if secret == "" {
			secret = os.Getenv(webhookSecretEnvVar)
		}
		hook, hookErr := sink.NewWebhookBatch(sink.WebhookBatchOptions{
			URL:            s.webhookURL,
			Secret:         []byte(secret),
			BatchSize:      s.webhookBatch,
			BatchTimeout:   s.webhookTimeout,
			Concurrency:    s.webhookConcurrency,
			MaxRetries:     s.webhookMaxRetry,
			Timeout:        s.webhookRequestTimeout,
			InitialBackoff: s.webhookInitialBackoff,
			MaxBackoff:     s.webhookMaxBackoff,
			Decode:         decode,
			OnError:        observeError,
		})
		if hookErr != nil {
			return nil, hookErr
		}
		s.constructedSinks = append(s.constructedSinks, hook)
		sinks = append(sinks, hook)
	}

	if s.cloudURL != "" || s.cloudBucket != "" {
		store, storeErr := s.objectStore()
		if storeErr != nil {
			return nil, storeErr
		}
		archive, archiveErr := sink.NewCloudStorage(sink.CloudStorageOptions{
			Store:        store,
			Prefix:       s.cloudPrefix,
			BatchRecords: s.cloudRecords,
			BatchBytes:   s.cloudBytes,
			MaxDelay:     s.cloudTimeout,
			Compress:     s.cloudCompress,
			Decode:       decode,
			Jitter:       0.2,
			OnError:      observeError,
		})
		if archiveErr != nil {
			return nil, archiveErr
		}
		s.constructedSinks = append(s.constructedSinks, archive)
		sinks = append(sinks, archive)
	}

	if s.syslogAddress != "" {
		// The writer redials after a collector restart and bounds every write
		// with a deadline (#540), so a dead or stalled collector cannot wedge
		// the stream.
		conn, dialErr := sink.DialSyslogWriter(s.syslogAddress, sink.SyslogDialOptions{})
		if dialErr != nil {
			return nil, dialErr
		}
		logSink, logErr := sink.NewSyslog(sink.SyslogOptions{
			Writer:   conn,
			Format:   sink.SyslogFormat(strings.ToLower(s.syslogFormat)),
			Facility: s.syslogFacility,
			AppName:  s.syslogAppName,
			Decode:   decode,
		})
		if logErr != nil {
			_ = conn.Close()
			return nil, logErr
		}
		s.constructedSinks = append(s.constructedSinks, logSink)
		sinks = append(sinks, logSink)
	}

	if s.esURL != "" {
		apiKey := s.esAPIKey
		if apiKey == "" {
			apiKey = os.Getenv(esAPIKeyEnvVar)
		}
		es, esErr := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: s.esURL, Index: s.esIndex, Username: s.esUsername, Password: s.esPassword, APIKey: apiKey, BatchSize: s.esBatchSize, MaxDelay: s.esFlushInterval, Decode: decode, MaxResponseBytes: s.esMaxResponseBytes})
		if esErr != nil {
			return nil, esErr
		}
		s.constructedSinks = append(s.constructedSinks, es)
		sinks = append(sinks, es)
	}
	if s.natsURL != "" {
		natsSink, natsErr := sink.NewNATSSink(sink.NATSOptions{URL: s.natsURL, Subject: s.natsSubject, JetStream: s.natsJetStream, Decode: decode})
		if natsErr != nil {
			return nil, natsErr
		}
		s.constructedSinks = append(s.constructedSinks, natsSink)
		sinks = append(sinks, natsSink)
	}
	zmqEndpoint := s.zmqPubEndpoint
	if zmqEndpoint == "" {
		zmqEndpoint = s.zmqEndpoint
	}
	if zmqEndpoint != "" {
		zmqSink, zmqErr := sink.NewZeroMQSink(sink.ZeroMQOptions{Endpoint: zmqEndpoint, Topic: s.zmqTopic, Decode: decode})
		if zmqErr != nil {
			return nil, zmqErr
		}
		s.constructedSinks = append(s.constructedSinks, zmqSink)
		sinks = append(sinks, zmqSink)
	}
	if s.parquetDir != "" {
		parquetSink, parquetErr := sink.NewParquet(context.Background(), sink.ParquetConfig{
			Dir:          s.parquetDir,
			Compression:  s.parquetCodec,
			RowGroupSize: s.parquetRowGroupSize,
			MaxFileBytes: s.parquetMaxSizeMB << 20,
		})
		if parquetErr != nil {
			return nil, parquetErr
		}
		s.constructedSinks = append(s.constructedSinks, parquetSink)
		sinks = append(sinks, parquetSink)
	}
	if s.amqpURL != "" {
		publisher, amqpErr := sink.NewAMQPPublisher(s.amqpURL, sink.AMQPOptions{
			Queue:        s.amqpQueue,
			Exchange:     s.amqpExchange,
			ExchangeKind: "topic",
		})
		if amqpErr != nil {
			return nil, amqpErr
		}
		amqpSink, amqpErr := sink.NewAMQP(sink.AMQPConfig{
			Queue:    s.amqpQueue,
			Exchange: s.amqpExchange,
			Decode:   decode,
		}, publisher)
		if amqpErr != nil {
			_ = publisher.Close()
			return nil, amqpErr
		}
		s.constructedSinks = append(s.constructedSinks, amqpSink)
		sinks = append(sinks, amqpSink)
	}
	if s.clickhouseAddr != "" {
		chSink, chErr := sink.NewClickHouse(context.Background(), sink.ClickHouseConfig{
			Addr:                  s.clickhouseAddr,
			Database:              s.clickhouseDB,
			User:                  s.clickhouseUser,
			Password:              s.clickhousePassword,
			BatchSize:             s.clickhouseBatchSize,
			TLS:                   s.clickhouseTLS,
			TLSCAFile:             s.clickhouseTLSCA,
			TLSCertFile:           s.clickhouseTLSCert,
			TLSKeyFile:            s.clickhouseTLSKey,
			TLSServerName:         s.clickhouseTLSServerName,
			TLSInsecureSkipVerify: s.clickhouseTLSInsecure,
			OnDrop: func(kind stream.Kind) {
				if s.metrics != nil {
					s.metrics.RecordDropped(string(kind))
				}
			},
		})
		if chErr != nil {
			return nil, chErr
		}
		s.constructedSinks = append(s.constructedSinks, chSink)
		sinks = append(sinks, chSink)
	}
	if s.sqsQueue != "" || s.snsTopic != "" {
		loadOpts := []func(*config.LoadOptions) error{}
		if s.awsRegion != "" {
			loadOpts = append(loadOpts, config.WithRegion(s.awsRegion))
		}
		cfg, awsErr := config.LoadDefaultConfig(context.Background(), loadOpts...)
		if awsErr != nil {
			return nil, fmt.Errorf("aws config: %w", awsErr)
		}
		batchSize := s.awsBatchSize
		if batchSize < 1 || batchSize > sink.AWSBatchLimit {
			batchSize = sink.AWSBatchLimit
		}
		if s.sqsQueue != "" {
			q, e := sink.NewAwsSqsSink(sqs.NewFromConfig(cfg), s.sqsQueue, strings.HasSuffix(s.sqsQueue, ".fifo"), decode)
			if e != nil {
				return nil, e
			}
			s.constructedSinks = append(s.constructedSinks, q)
			sinks = append(sinks, stream.NewBatcher(q, stream.BatcherOptions{
				MaxRecords: batchSize,
				MaxDelay:   s.awsFlushInterval,
				OnError:    observeError,
			}))
		}
		if s.snsTopic != "" {
			n, e := sink.NewAwsSnsSink(sns.NewFromConfig(cfg), s.snsTopic, strings.HasSuffix(s.snsTopic, ".fifo"), decode)
			if e != nil {
				return nil, e
			}
			s.constructedSinks = append(s.constructedSinks, n)
			sinks = append(sinks, stream.NewBatcher(n, stream.BatcherOptions{
				MaxRecords: batchSize,
				MaxDelay:   s.awsFlushInterval,
				OnError:    observeError,
			}))
		}
	}
	if s.kinesisStream != "" {
		partitionBy, err := sink.ParseKafkaPartition(s.kinesisPartitionBy)
		if err != nil {
			return nil, err
		}
		batchSize := s.kinesisBatchSize
		if batchSize < 1 || batchSize > sink.KinesisBatchLimit {
			batchSize = sink.KinesisBatchLimit
		}
		maxRetries := s.kinesisMaxRetries
		if maxRetries == 0 {
			maxRetries = -1
		}
		ks, ksErr := sink.NewKinesisSink(sink.KinesisOptions{
			Stream:       s.kinesisStream,
			Region:       s.awsRegion,
			Endpoint:     s.kinesisEndpoint,
			AccessKey:    os.Getenv(awsAccessKeyEnvVar),
			SecretKey:    os.Getenv(awsSecretKeyEnvVar),
			SessionToken: os.Getenv(awsSessionEnvVar),
			PartitionBy:  partitionBy,
			Decode:       decode,
			MaxRetries:   maxRetries,
		})
		if ksErr != nil {
			return nil, ksErr
		}
		s.constructedSinks = append(s.constructedSinks, ks)
		sinks = append(sinks, stream.NewBatcher(ks, stream.BatcherOptions{
			MaxRecords: batchSize,
			MaxDelay:   s.kinesisFlushInterval,
			OnError:    observeError,
		}))
	}
	if s.redisStream != "" {
		rs, rsErr := sink.NewRedisStreamSink(sink.RedisStreamOptions{
			URL:    s.redisURL,
			Stream: s.redisStream,
			MaxLen: s.redisMaxLen,
			AutoID: s.redisAutoID,
			Decode: decode,
		})
		if rsErr != nil {
			return nil, rsErr
		}
		s.constructedSinks = append(s.constructedSinks, rs)
		batchSize := s.redisBatchSize
		if batchSize < 1 {
			batchSize = 100
		}
		sinks = append(sinks, stream.NewBatcher(rs, stream.BatcherOptions{
			MaxRecords: batchSize,
			MaxDelay:   s.redisFlushInterval,
			OnError:    observeError,
		}))
	}
	if s.pubsubTopic != "" {
		client, pubErr := pubsub.NewClient(context.Background(), strings.TrimPrefix(strings.Split(s.pubsubTopic, "/topics/")[0], "projects/"))
		if pubErr != nil {
			return nil, fmt.Errorf("pubsub client: %w", pubErr)
		}
		parts := strings.Split(s.pubsubTopic, "/topics/")
		if len(parts) != 2 || parts[1] == "" {
			_ = client.Close()
			return nil, fmt.Errorf("--sink-pubsub-topic must be projects/PROJECT/topics/TOPIC")
		}
		publisher := client.Publisher(s.pubsubTopic)
		ordering := sink.PubSubOrdering(strings.ToLower(strings.TrimSpace(s.pubsubOrdering)))
		if ordering == "" {
			ordering = sink.PubSubOrderingContract
		}
		if ordering == sink.PubSubOrderingContract {
			publisher.EnableMessageOrdering = true
		}
		p, e := sink.NewPubSubSinkWithOptions(sink.AdaptPubSubPublisher(publisher), sink.PubSubOptions{
			Decode:   decode,
			Ordering: ordering,
		})
		if e != nil {
			_ = client.Close()
			return nil, e
		}
		s.constructedSinks = append(s.constructedSinks, client)
		sinks = append(sinks, p)
	}
	if s.execCommand != "" {
		execSink, execErr := sink.NewExecSink(s.execOptions(decode))
		if execErr != nil {
			return nil, execErr
		}
		s.constructedSinks = append(s.constructedSinks, execSink)
		sinks = append(sinks, execSink)
	}
	if s.sqlitePath != "" {
		sqliteSink, sqliteErr := sink.NewSQLite(context.Background(), sink.SQLiteConfig{
			Path:                s.sqlitePath,
			Table:               s.sqliteTable,
			BatchSize:           s.sqliteBatchSize,
			FlushInterval:       s.sqliteFlushInterval,
			FlushTimeout:        s.sqliteFlushTimeout,
			RetentionMaxAge:     s.sqliteRetentionMaxAge,
			RetentionMaxRecords: s.sqliteRetentionRecords,
		})
		if sqliteErr != nil {
			return nil, sqliteErr
		}
		s.constructedSinks = append(s.constructedSinks, sqliteSink)
		sinks = append(sinks, sqliteSink)
	}
	if dsn := s.resolvedTimescaleDSN(); dsn != "" {
		tsSink, tsErr := newTimescaleSink(context.Background(), dsn, sink.TimescaleConfig{
			Table:               s.timescaleTable,
			BatchSize:           s.timescaleBatchSize,
			FlushInterval:       s.timescaleFlushInterval,
			TransactionalCursor: s.timescaleTransactional,
			CursorTable:         s.timescaleCursorTable,
			CursorKey:           s.timescaleCursorKey,
			LeaseTable:          s.timescaleLeaseTable,
			LeaseName:           s.timescaleLeaseName,
		})
		if tsErr != nil {
			return nil, tsErr
		}
		s.constructedSinks = append(s.constructedSinks, tsSink)
		sinks = append(sinks, tsSink)
	}

	if len(sinks) == 1 {
		return base, nil
	}
	if s.fanoutAsync {
		var dlq stream.Sink
		var dlqFile *os.File
		if sink.OverflowPolicy(s.fanoutOverflow) == sink.OverflowDLQ {
			file, openErr := os.OpenFile(s.fanoutDLQPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if openErr != nil {
				return nil, fmt.Errorf("opening fanout dead letter queue: %w", openErr)
			}
			dlqFile = file
			dlq = sink.NewNDJSON(file, decode)
		}

		async := sink.NewAsyncFanout(sinks, sink.AsyncFanoutOptions{
			Buffer:  s.fanoutBuffer,
			Policy:  sink.OverflowPolicy(s.fanoutOverflow),
			DLQ:     dlq,
			OnError: observeError,
		})
		// The async sink closes every sink it wraps, so only the dead letter
		// file it does not own is tracked separately.
		s.constructedSinks = nil
		if dlqFile != nil {
			s.constructedSinks = append(s.constructedSinks, dlqFile)
		}
		s.constructedSinks = append(s.constructedSinks, async)
		return async, nil
	}
	opts := sink.MultiSinkOptions{
		Policy:           sink.MultiSinkPolicy(s.failurePolicy),
		OnError:          observeError,
		BreakerThreshold: s.breakerThreshold,
		BreakerCooldown:  s.breakerCooldown,
	}
	if p := sink.MultiSinkPolicy(s.failurePolicy); p == sink.MultiSinkDLQ || p == sink.MultiSinkContinueAndDLQ {
		file, openErr := os.OpenFile(s.failureDLQPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if openErr != nil {
			return nil, fmt.Errorf("opening the sink failure dead letter queue: %w", openErr)
		}
		s.constructedSinks = append(s.constructedSinks, file)
		// Dead letter entries in the DLQ format, so `prism dlq replay` can
		// send them again once the output is back.
		opts.OnFailure = sink.DeadLetterTo(file, nil)
	}
	return sink.NewMultiSink(sinks, opts)
}

func (s *sinkFlags) batchAzureSink(inner stream.Sink, batchSize int, onError func(error)) stream.Sink {
	if s.azureFlushInterval <= 0 {
		return inner
	}
	if batchSize <= 0 {
		batchSize = sink.DefaultAzureBatchSize
	}
	return &closingBatcher{
		Batcher: stream.NewBatcher(inner, stream.BatcherOptions{
			MaxRecords: batchSize,
			MaxDelay:   s.azureFlushInterval,
			OnError:    onError,
		}),
		inner: inner,
	}
}

// closingBatcher flushes through the Batcher on Close and also closes the
// wrapped sink, because Batcher.Close stops at flushing and does not own the
// child. MultiSink closes its children; this keeps the Azure SDK sender/client
// from leaking on shutdown.
type closingBatcher struct {
	*stream.Batcher
	inner stream.Sink
	once  sync.Once
	err   error
}

func (c *closingBatcher) Close() error {
	c.once.Do(func() {
		c.err = c.Batcher.Close()
		if closer, ok := c.inner.(io.Closer); ok {
			c.err = errors.Join(c.err, closer.Close())
		}
	})
	return c.err
}

func (s *sinkFlags) resolvedAzureConnectionString() string {
	if s.azureConnectionString != "" {
		return s.azureConnectionString
	}
	return os.Getenv(azureConnStringEnvVar)
}

func (s *sinkFlags) resolvedAzureClientSecret() string {
	if s.azureClientSecret != "" {
		return s.azureClientSecret
	}
	return os.Getenv(azureClientSecretEnvVar)
}

func (s *sinkFlags) azureAuth() sink.AzureAuthOptions {
	return sink.AzureAuthOptions{
		ConnectionString:        s.resolvedAzureConnectionString(),
		Namespace:               s.azureNamespace,
		UseManagedIdentity:      s.azureManagedIdentity,
		ManagedIdentityClientID: s.azureManagedIdentityID,
		TenantID:                s.azureTenantID,
		ClientID:                s.azureClientID,
		ClientSecret:            s.resolvedAzureClientSecret(),
	}
}

func (s *sinkFlags) resolvedTimescaleDSN() string {
	if s.timescaleDSN != "" {
		return s.timescaleDSN
	}
	return os.Getenv(timescaleDSNEnvVar)
}

func (s *sinkFlags) resolvedTelegramToken() string {
	if s.alertTelegramToken != "" {
		return s.alertTelegramToken
	}
	return os.Getenv(alertTelegramTokenEnvVar)
}

func (s *sinkFlags) resolvedPagerDutyKey() string {
	if s.alertPagerDutyRoutingKey != "" {
		return s.alertPagerDutyRoutingKey
	}
	return os.Getenv(alertPagerDutyKeyEnvVar)
}

func (s *sinkFlags) validateAlerts() error {
	tgToken := s.resolvedTelegramToken()
	if tgToken != "" && strings.TrimSpace(s.alertTelegramChatID) == "" {
		return fmt.Errorf("--alert-telegram-token requires --alert-telegram-chat-id")
	}
	if strings.TrimSpace(s.alertTelegramChatID) != "" && tgToken == "" {
		return fmt.Errorf("--alert-telegram-chat-id requires --alert-telegram-token")
	}
	for _, spec := range s.alertRules {
		if _, err := ParseAlertRule(spec); err != nil {
			return err
		}
	}
	return nil
}

// buildAlertEngine constructs a ruleEngine with all configured alert rules and
// Telegram/PagerDuty dispatchers. Returns nil when no alert rules or
// dispatchers are configured.
func (s *sinkFlags) buildAlertEngine(onError func(error)) (*ruleEngine, error) {
	tgToken := s.resolvedTelegramToken()
	pdKey := s.resolvedPagerDutyKey()
	if len(s.alertRules) == 0 && tgToken == "" && pdKey == "" {
		return nil, nil
	}

	engine := NewRuleEngine()
	for _, spec := range s.alertRules {
		rule, err := ParseAlertRule(spec)
		if err != nil {
			return nil, err
		}
		if err := engine.AddAlertRule(rule); err != nil {
			return nil, err
		}
	}

	if tgToken != "" {
		tg, err := sink.NewTelegramSink(sink.TelegramOptions{
			Token:    tgToken,
			ChatID:   s.alertTelegramChatID,
			Endpoint: s.alertTelegramEndpoint,
			OnError:  onError,
		})
		if err != nil {
			_ = engine.Close()
			return nil, err
		}
		engine.AddAlertSink(tg)
	}
	if pdKey != "" {
		pd, err := sink.NewPagerDutySink(sink.PagerDutyOptions{
			RoutingKey: pdKey,
			Endpoint:   s.alertPagerDutyEndpoint,
			OnError:    onError,
		})
		if err != nil {
			_ = engine.Close()
			return nil, err
		}
		engine.AddAlertSink(pd)
	}
	return engine, nil
}

func (s *sinkFlags) objectStore() (sink.ObjectStore, error) {
	switch strings.ToLower(s.cloudProvider) {
	case "gcs":
		token := os.Getenv(gcsTokenEnvVar)
		if token == "" {
			return nil, fmt.Errorf("--cloud-provider gcs needs %s", gcsTokenEnvVar)
		}
		return sink.NewGCSStore(sink.GCSOptions{
			Endpoint:    s.cloudURL,
			Bucket:      s.cloudBucket,
			AccessToken: token,
		})
	case "s3":
		region := s.cloudRegion
		if region == "" {
			region = s.awsRegion
		}
		return sink.NewS3Store(sink.S3Options{
			Endpoint:      s.cloudURL,
			Bucket:        s.cloudBucket,
			Region:        region,
			AccessKey:     os.Getenv(awsAccessKeyEnvVar),
			SecretKey:     os.Getenv(awsSecretKeyEnvVar),
			SessionToken:  os.Getenv(awsSessionEnvVar),
			VirtualHosted: !s.cloudPathStyle,
		})
	default:
		return nil, fmt.Errorf(`invalid --cloud-provider %q: want "s3" or "gcs"`, s.cloudProvider)
	}
}

// flagChanged reports whether the user set the named flag on cmd. It is
// false for a nil command or a flag cmd does not define, as when a test
// builds the flag structs directly.
func flagChanged(cmd *cobra.Command, name string) bool {
	if cmd == nil {
		return false
	}
	f := cmd.Flags().Lookup(name)
	return f != nil && f.Changed
}
