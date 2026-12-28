package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	lensformat "github.com/stellar-optics/stellar-xdr-lens/pkg/lens/format"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// streamFlags are the options shared by every streaming command.
type streamFlags struct {
	follow           bool
	from             uint32
	since            time.Duration
	rewind           string
	limit            int
	asJSON           bool
	format           string
	csvFields        string
	tsv              bool
	raw              bool
	compact          bool
	poll             time.Duration
	heartbeat        time.Duration
	pageSize         uint
	retries          int
	retryBackoff     time.Duration // first retry wait; see backoff
	retryBackoffMax  time.Duration // retry wait ceiling; see backoff
	adaptive         bool
	backfillWorkers  int
	batch            bool
	batchSize        int
	batchTimeout     time.Duration
	gapStrategy      string
	maxGapRecoveries int
	// gapArchiveURL is the history archive used by --gap-strategy archive.
	gapArchiveURL string
	// gapArchiveMode selects how archive ledgers become records: "ledger"
	// emits one ledger record per ledger, and "events" extracts Soroban events.
	gapArchiveMode string
	// pgDSN enables durable cursors in PostgreSQL. Empty means off, subject
	// to the environment default resolved in runStream.
	pgDSN   string
	statePG string
	// pgCursorKey overrides the derived cursor row name.
	pgCursorKey string
	// derivedKey is computed by each command from its own query before
	// runStream, because only the command knows which filters select records.
	// See cursorKey.
	derivedKey string

	// Broker output. When configured, records are published to the broker
	// instead of written to stdout.
	kafkaBrokers             []string
	kafkaTopic               string
	kafkaPartitionBy         string
	kafkaHeaders             bool
	kafkaFormat              string
	kafkaSchemaRegistryURL   string
	kafkaSchemaRegistryUser  string
	kafkaSchemaRegistryPass  string
	kafkaSchemaRegistryToken string
	kafkaSchemaRegistryCA    string
	kafkaSchemaRegistryCert  string
	kafkaSchemaRegistryKey   string
	kafkaSchemaRegistryInsec bool
	amqpURL                  string
	amqpQueue                string
	amqpExchange             string
	amqpRoutingKey           string

	// decodeSpec resolves each contract's ABI and renders event topics and
	// payloads with their declared field names.
	decodeSpec bool
	// dryRun replaces the configured sinks with a reporter that describes
	// matches without delivering them (--dry-run-sinks).
	dryRun bool

	quiet     bool
	verbosity int
	stats     bool
	statsBar  bool
	// statusBar shows the ANSI footer while following on a terminal. It is on
	// by default and turns itself off when stdout is redirected.
	statusBar bool
	process   func([]stream.Record) ([]stream.Record, error)
	filter    stream.RecordFilter

	sinks sinkFlags

	output         string
	rotateSize     int64
	rotateInterval time.Duration
	rotateCompress bool
	rotateKeep     int

	stateFile string
	walDir    string
	resume    bool
	// state selects and bounds this stream's partition of a shared
	// --state-file; see flags.go.
	state         stateFlags
	pruneInterval time.Duration
	pruneKeep     int
	pruneMaxAge   time.Duration
	// checkpointInterval bounds how long emitted progress waits for a
	// flush-aligned checkpoint.
	checkpointInterval time.Duration
	// checkpointBatch groups ledger-boundary checkpoints in --checkpoint
	// ledger mode.
	checkpointBatch time.Duration

	// statePassphraseEnv names the environment variable holding the
	// passphrase that encrypts the state file.
	statePassphraseEnv string
	// statePassphraseFile names the file holding the passphrase that
	// encrypts the state file.
	statePassphraseFile string
	// stateKMSProvider is "aws" or "gcp": the key management service that
	// holds the key of the state file.
	stateKMSProvider string
	// stateKMSKeyID identifies the key in the key management service.
	stateKMSKeyID string
	kmsKeyID      string
	// stateKMSRegion is the region of the AWS key.
	stateKMSRegion string
	// stateKMSEndpoint overrides the KMS service URL.
	stateKMSEndpoint string

	// stateRedisURL is the Redis instance backing cursor metadata.
	stateRedisURL string
	// stateRedisKey is the Redis key holding cursor metadata.
	stateRedisKey            string
	stateRedisCA             string
	stateRedisCert           string
	stateRedisKeyFile        string
	stateRedisSentinels      []string
	stateRedisSentinelMaster string
	stateRedisCluster        bool
	// stateRedisTimeout is the default I/O timeout for each Redis command
	// and dial. Zero uses the client default.
	stateRedisTimeout time.Duration
	// stateRedisPoolSize is the maximum number of idle Redis connections
	// kept for reuse. Zero uses the client default.
	stateRedisPoolSize int
	// stateRedisIdleTimeout closes pooled Redis connections idle longer
	// than this. Zero uses the client default.
	stateRedisIdleTimeout time.Duration
	// stateKMSTokenEnv names the environment variable holding the token
	// used to reach the GCP key service.
	stateKMSTokenEnv string
	// stateAllowRewind accepts an encrypted state file whose sequence moved
	// backwards (an older valid blob or snapshot).
	stateAllowRewind bool

	// haBackend selects the leader election backend: file, postgres, redis or
	// kubernetes. Empty defaults to file when haLeaseFile is set.
	haBackend string
	// haLeaseFile is the lease file of the active-passive election. When
	// it is set, only the instance holding the lease streams.
	haLeaseFile string
	// haLeaseName is the logical lease name/key for postgres, redis and
	// kubernetes backends.
	haLeaseName string
	// haPGDSN is the PostgreSQL DSN for --ha-backend postgres (falls back to
	// --pg-dsn / $PRISM_PG_DSN).
	haPGDSN string
	// haPGTable is the PostgreSQL table for --ha-backend postgres.
	haPGTable string
	// haRedisURL is the Redis URL for --ha-backend redis (falls back to
	// --state-redis-url / $PRISM_STATE_REDIS_URL).
	haRedisURL string
	// haK8sNamespace is the Kubernetes namespace for --ha-backend kubernetes.
	haK8sNamespace string
	// haK8sLeaseName overrides the Kubernetes Lease object name.
	haK8sLeaseName string
	// haHolder overrides the holder identity written to the lease record.
	haHolder string
	// haHeartbeat is how often the leader renews the lease.
	haHeartbeat time.Duration
	// haTTL is how long the lease stays valid without a renewal.
	haTTL time.Duration
	// haStandbyPoll is how often a standby asks for the lease.
	haStandbyPoll time.Duration

	// healthPort is the port the liveness and readiness probes are served
	// on. Zero leaves them off.
	healthPort int
	// maxLag is how many ledgers the stream may be behind before it stops
	// being ready.
	maxLag uint32

	// drainTimeout bounds how long a shutdown may take to flush the
	// records in memory and commit the final cursor.
	drainTimeout time.Duration

	// dlqFile is the optional dead letter queue. When set, records that fail
	// validation or delivery are written there instead of stopping the run.
	dlqFile string
	// dlqDir writes one JSON file per failed record instead of appending to a
	// shared queue file, so each failure can be inspected and replayed alone.
	dlqDir           string
	maxRecordRetries int

	// stateKey identifies this stream inside the cursor metadata file. Two
	// runs share a key only when they watch the same thing, so a recorded
	// cursor is never applied to a different set of filters.
	stateKey string

	// topicPatterns and fanoutDir are events-only; the other commands leave
	// them empty, which is what keeps runStream generic.
	topicPatterns []string
	fanoutDir     string

	// aggregate, aggregateWindow and aggregateEvery are events-only. With
	// aggregate set, records feed a sliding time window and rolling
	// throughput is printed in place of each event.
	aggregate       bool
	aggregateWindow time.Duration
	aggregateEvery  time.Duration

	// dedupWindow is the events-only re-poll de-duplicator window. Zero
	// disables it.
	dedupWindow int
	// dedupPersist is how many of the window's most recent fingerprints
	// each --state-file checkpoint stores. Zero disables persistence.
	dedupPersist int

	// sampleRate is the fraction of events to keep (0.0 to 1.0). Zero disables sampling.
	sampleRate float64
	// maxRate is the maximum number of events per second to emit. Zero disables rate limiting.
	maxRate     float64
	untilLedger uint32
	untilTime   string

	// excludeTopics are topic patterns to exclude (base64 ScVal or symbol string).
	excludeTopics []string
	// excludeContracts are contract IDs to exclude.
	excludeContracts []string
}

func (s *streamFlags) register(cmd *cobra.Command, defaultPage uint) {
	before := flagNames(cmd)
	cmd.Flags().BoolVarP(&s.follow, "follow", "f", false,
		"keep streaming as new ledgers close, like tail -f")
	cmd.Flags().Uint32Var(&s.from, "from", 0,
		"start from this ledger and continue forward (default: the latest ledger)")
	cmd.Flags().Uint32Var(&s.untilLedger, "until-ledger", 0,
		"stop after this ledger, inclusive: its records are emitted, the next ledger's are not (alias --to-ledger; 0 means no end bound)")
	cmd.Flags().StringVar(&s.untilTime, "until-time", "",
		"stop after this RFC3339 ledger close time, inclusive: a ledger closed exactly then is emitted, a later one is not (alias --until)")
	// --to-ledger and --until are accepted as other names for the end bound,
	// so both spellings set the same flag and the same validation applies.
	cmd.Flags().SetNormalizeFunc(func(_ *pflag.FlagSet, name string) pflag.NormalizedName {
		switch name {
		case "to-ledger":
			return "until-ledger"
		case "until":
			return "until-time"
		}
		return pflag.NormalizedName(name)
	})
	cmd.Flags().DurationVar(&s.since, "since", 0,
		"start about this long ago, e.g. --since 10m; converted to an approximate start ledger (mutually exclusive with --from)")
	cmd.Flags().StringVar(&s.rewind, "rewind", "",
		"step back from the start point and reprocess those records: a ledger count (500) or a duration (30m); while following, SIGUSR2 steps back again")
	cmd.Flags().IntVarP(&s.limit, "limit", "n", 0,
		"stop after this many records (0 means unlimited)")
	cmd.Flags().BoolVar(&s.asJSON, "json", false,
		"emit NDJSON, one record per line")
	cmd.Flags().StringVar(&s.format, "format", "", "output format: csv or tsv (default is human-readable; --json remains supported)")
	cmd.Flags().StringVar(&s.csvFields, "csv-fields", "", "comma-separated CSV/TSV columns: timestamp,ledger,tx_hash,contract_id,topics,value")
	cmd.Flags().BoolVar(&s.tsv, "tsv", false, "write tab-separated output (equivalent to --format tsv)")
	cmd.Flags().BoolVar(&s.raw, "raw", false,
		"leave XDR base64-encoded instead of decoding it")
	cmd.Flags().BoolVar(&s.compact, "compact", false,
		"print only the header line for each record, omitting decoded payloads")
	cmd.Flags().DurationVar(&s.poll, "poll", stream.DefaultPollInterval,
		"how long to wait between polls once caught up")
	cmd.Flags().DurationVar(&s.heartbeat, "heartbeat", 0,
		"print a line on stderr after this long waiting in silence (with --follow; 0 disables)")
	cmd.Flags().UintVar(&s.pageSize, "page-size", defaultPage,
		"how many records to request per RPC call")
	cmd.Flags().Float64Var(&s.sampleRate, "sample", 0,
		"fraction of records to emit deterministically (0.0 < ratio <= 1.0; 0 disables)")
	cmd.Flags().IntVar(&s.retries, "max-retries", 0,
		"give up after this many consecutive RPC failures (0 means never give up)")
	defaultBackoff := stream.DefaultBackoff()
	cmd.Flags().DurationVar(&s.retryBackoff, "retry-backoff", defaultBackoff.Initial,
		"wait before the first retry of a failed RPC call; each further retry doubles it, with jitter (0 uses the default)")
	cmd.Flags().DurationVar(&s.retryBackoffMax, "retry-backoff-max", defaultBackoff.Max,
		"longest wait between retries of a failed RPC call (0 uses the default)")
	cmd.Flags().StringVar(&s.pgDSN, "pg-dsn", "",
		"PostgreSQL DSN for a durable cursor, so a restart resumes where this run stopped (default $"+envPGDSN+"; also @/path/to/file or --pg-dsn-file; empty disables persistence)")
	cmd.Flags().StringVar(&s.statePG, "state-pg", "",
		"alias for --pg-dsn: PostgreSQL DSN for a durable cursor (also --state-pg-file)")
	cmd.Flags().StringVar(&s.pgCursorKey, "pg-cursor-key", "",
		"cursor row to save and resume under (default: <command>/<hash of --from and filters, so each distinct stream resumes itself)")
	cmd.Flags().BoolVar(&s.adaptive, "adaptive", false,
		"schedule each poll for the predicted next ledger close, from a moving average of recent close intervals (with --follow)")
	cmd.Flags().IntVar(&s.backfillWorkers, "backfill-workers", 1,
		"fetch historical pages concurrently with this many workers when --from is set (1 means sequential)")
	cmd.Flags().BoolVar(&s.batch, "batch", false,
		"buffer records and flush them in batches")
	cmd.Flags().IntVar(&s.batchSize, "batch-size", 100,
		"flush a batch after this many records (0 means only the timeout triggers)")
	cmd.Flags().DurationVar(&s.batchTimeout, "batch-timeout", 250*time.Millisecond,
		"flush a batch after this long (0 means only the record count triggers)")
	cmd.Flags().StringVar(&s.gapStrategy, "gap-strategy", string(stream.GapFail),
		`what to do when retention pruned records: "fail" (exit 2), "resume" from the oldest retained ledger, or "archive" to backfill from a Stellar History Archive`)
	cmd.Flags().IntVar(&s.maxGapRecoveries, "max-gap-recoveries", 0,
		"limit how many times --gap-strategy resume or archive may recover (0 means no limit)")
	cmd.Flags().StringVar(&s.gapArchiveURL, "archive-url", "",
		"base URL or filesystem path of the Stellar History Archive used by --gap-strategy archive")
	cmd.Flags().StringVar(&s.gapArchiveURL, "gap-archive-url", "",
		"alias for --archive-url")
	cmd.Flags().BoolVar(&s.quiet, "quiet", false,
		"suppress diagnostic output on stderr; only emit final exit code")
	cmd.Flags().BoolVar(&s.stats, "stats", false,
		"print a run summary on exit: records processed, duplicates dropped, retries and elapsed time")
	cmd.Flags().BoolVar(&s.dryRun, "dry-run-sinks", false,
		"validate filters and report matches without writing to configured sinks (the global --dry-run runs readiness checks and exits)")
	cmd.Flags().BoolVar(&s.statusBar, "status-bar", true,
		"show a live ANSI status bar with ledger, event and lag counters (default on a terminal; disabled when stdout is not a terminal)")
	cmd.Flags().BoolVar(&s.statsBar, "stats-bar", false,
		"deprecated alias for --status-bar (with --follow and a terminal stdout)")
	cmd.Flags().StringVar(&s.output, "output-file", "",
		"append records to this file instead of stdout")
	cmd.Flags().Int64Var(&s.rotateSize, "rotate-size", 0,
		"rotate the output file before a write would exceed this many bytes (0 disables)")
	cmd.Flags().DurationVar(&s.rotateInterval, "rotate-interval", 0,
		"rotate the output file after this long (0 disables)")
	cmd.Flags().BoolVar(&s.rotateCompress, "rotate-compress", false,
		"gzip rotated output files")
	cmd.Flags().IntVar(&s.rotateKeep, "rotate-keep", 0,
		"keep at most this many rotated files (0 keeps all)")
	cmd.Flags().StringVar(&s.stateFile, "state-file", "",
		"record cursor metadata in this file, so a later run can resume from it")
	cmd.Flags().StringVar(&s.walDir, "wal-dir", "",
		"directory for the write-ahead log that journals in-flight pages before sink delivery")
	cmd.Flags().BoolVar(&s.resume, "resume", false,
		"resume from the last cursor recorded in --state-file")
	cmd.Flags().DurationVar(&s.pruneInterval, "prune-interval", stream.DefaultPruneInterval,
		"how often to compact the cursor metadata file in the background (0 compacts once)")
	cmd.Flags().IntVar(&s.pruneKeep, "prune-keep", stream.DefaultPruneKeep,
		"keep at most this many cursor metadata entries per stream (0 keeps all)")
	cmd.Flags().DurationVar(&s.pruneMaxAge, "prune-max-age", 0,
		"drop cursor metadata entries older than this (0 keeps entries regardless of age)")
	cmd.Flags().StringVar(&s.statePassphraseEnv, "state-passphrase-env", "",
		"encrypt the state file with a passphrase read from this environment variable")
	cmd.Flags().StringVar(&s.statePassphraseFile, "state-passphrase-file", "",
		"encrypt the state file with a passphrase read from this file")
	cmd.Flags().StringVar(&s.stateKMSProvider, "state-kms-provider", "",
		`encrypt the state file with a key management service: "aws" or "gcp"`)
	cmd.Flags().StringVar(&s.stateKMSKeyID, "state-kms-key-id", "",
		"the key to use in the key management service (an ARN for AWS, a resource name for GCP)")
	cmd.Flags().BoolVar(&s.stateAllowRewind, "state-allow-rewind", false,
		"accept an encrypted state file whose sequence moved backwards (older valid blob or snapshot)")
	cmd.Flags().StringVar(&s.kmsKeyID, "kms-key-id", "",
		"alias for --state-kms-key-id: the key to use in the key management service")
	cmd.Flags().StringVar(&s.stateKMSRegion, "state-kms-region", "",
		"region of the AWS key (default from AWS SDK config or us-east-1)")
	cmd.Flags().StringVar(&s.stateKMSEndpoint, "state-kms-endpoint", "",
		"override the KMS endpoint URL")
	cmd.Flags().StringVar(&s.stateKMSTokenEnv, "state-kms-token-env", gcsTokenEnvVar,
		"environment variable holding the OAuth token used to reach the GCP key service")
	cmd.Flags().StringVar(&s.stateRedisURL, "state-redis-url", "",
		"Redis URL for durable cursor metadata, e.g. redis://user:password@localhost:6379/0 (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file)")
	cmd.Flags().StringVar(&s.stateRedisKey, "state-redis-key", "",
		"Redis key for durable cursor metadata (default prism:cursor:<stream_name>)")
	cmd.Flags().StringVar(&s.stateRedisCA, "state-redis-ca", "",
		"path to PEM CA bundle for verifying Redis TLS certificates")
	cmd.Flags().StringVar(&s.stateRedisCert, "state-redis-cert", "",
		"path to PEM client certificate for Redis mTLS")
	cmd.Flags().StringVar(&s.stateRedisKeyFile, "state-redis-key-file", "",
		"path to PEM client private key for Redis mTLS (also --state-redis-cert-key)")
	cmd.Flags().StringVar(&s.stateRedisKeyFile, "state-redis-cert-key", "",
		"alias for --state-redis-key-file")
	cmd.Flags().StringSliceVar(&s.stateRedisSentinels, "state-redis-sentinel", nil,
		"Redis Sentinel address(es) (host:port) for master discovery")
	cmd.Flags().StringVar(&s.stateRedisSentinelMaster, "state-redis-sentinel-master", "",
		"Redis Sentinel master name")
	cmd.Flags().BoolVar(&s.stateRedisCluster, "state-redis-cluster", false,
		"enable Redis Cluster MOVED/ASK redirect handling")
	cmd.Flags().DurationVar(&s.stateRedisTimeout, "state-redis-timeout", 0,
		"default I/O timeout for each Redis command and dial (0 uses 5s)")
	cmd.Flags().IntVar(&s.stateRedisPoolSize, "state-redis-pool-size", 0,
		"maximum idle Redis connections kept for reuse (0 uses 4)")
	cmd.Flags().DurationVar(&s.stateRedisIdleTimeout, "state-redis-idle-timeout", 0,
		"close pooled Redis connections idle longer than this (0 uses 5m)")
	cmd.Flags().StringVar(&s.haBackend, "ha-backend", "",
		`leader election backend: "file", "postgres", "redis", or "kubernetes" (defaults to "file" when --ha-lease-file is set)`)
	cmd.Flags().StringVar(&s.haLeaseFile, "ha-lease-file", "",
		"run as an active-passive pair, taking this lease file as the lock; only the leader streams")
	cmd.Flags().StringVar(&s.haLeaseName, "ha-lease-name", stream.DefaultPGLeaseName,
		"logical lease name/key for postgres, redis, and kubernetes HA backends")
	cmd.Flags().StringVar(&s.haPGDSN, "ha-pg-dsn", "",
		"PostgreSQL DSN for --ha-backend postgres (defaults to --pg-dsn / $"+envPGDSN+")")
	cmd.Flags().StringVar(&s.haPGTable, "ha-pg-table", stream.DefaultPGLeaseTable,
		"PostgreSQL table holding leader leases for --ha-backend postgres")
	cmd.Flags().StringVar(&s.haRedisURL, "ha-redis-url", "",
		"Redis URL for --ha-backend redis (defaults to --state-redis-url / $PRISM_STATE_REDIS_URL)")
	cmd.Flags().StringVar(&s.haK8sNamespace, "ha-k8s-namespace", "",
		"Kubernetes namespace for --ha-backend kubernetes (defaults to $POD_NAMESPACE or in-cluster service account namespace)")
	cmd.Flags().StringVar(&s.haK8sLeaseName, "ha-k8s-lease-name", "",
		"Kubernetes Lease object name for --ha-backend kubernetes (defaults to --ha-lease-name)")
	cmd.Flags().StringVar(&s.haHolder, "ha-holder", "",
		"holder identity recorded in the HA lease (defaults to $POD_NAME or hostname-pid)")
	cmd.Flags().DurationVar(&s.haHeartbeat, "ha-heartbeat", stream.DefaultHAHeartbeat,
		"how often the leader renews the lease")
	cmd.Flags().DurationVar(&s.haTTL, "ha-ttl", stream.DefaultHATTL,
		"how long the lease stays valid without a renewal")
	cmd.Flags().DurationVar(&s.haStandbyPoll, "ha-standby-poll", stream.DefaultHAStandbyPoll,
		"how often a standby polls for the lease; bounds failover time after the leader exits")
	registerFlagCompletion(cmd, "ha-backend", "file", "postgres", "redis", "kubernetes")
	cmd.Flags().IntVar(&s.healthPort, "health-port", 0,
		"serve /healthz, /readyz and /metrics on this port (0 disables the health server)")
	cmd.Flags().Uint32Var(&s.maxLag, "max-lag", 0,
		"ledgers the stream may be behind before /readyz reports a failure (0 means no limit)")
	cmd.Flags().DurationVar(&s.drainTimeout, "drain-timeout", DefaultDrainTimeout,
		"how long a shutdown may take to flush records and commit the final cursor")
	cmd.Flags().StringVar(&s.dlqFile, "dlq-file", "",
		"append malformed or undeliverable records to this file as NDJSON instead of stopping the stream")
	cmd.Flags().StringVar(&s.dlqDir, "dlq-dir", "",
		"write each malformed or undeliverable record to its own <timestamp>_<id>.json file in this directory, retrying transient failures with exponential backoff")
	cmd.Flags().IntVar(&s.maxRecordRetries, "max-record-retries", 0,
		"retry a failed record this many times before writing it to the dead-letter queue")
	cmd.Flags().StringSliceVar(&s.kafkaBrokers, "kafka-brokers", nil,
		"Kafka broker addresses (comma-separated); requires --kafka-topic")
	cmd.Flags().StringVar(&s.kafkaTopic, "kafka-topic", "",
		"publish records as JSON to this Kafka topic instead of stdout; requires --kafka-brokers")
	cmd.Flags().StringVar(&s.kafkaPartitionBy, "kafka-partition-by", string(sink.PartitionContract),
		`Kafka message key: "contract" keeps one contract's records ordered on one partition, "tx" keys by transaction hash, "record" keys by record ID`)
	cmd.Flags().BoolVar(&s.kafkaHeaders, "kafka-headers", true,
		"attach prism-* metadata headers to Kafka messages")
	cmd.Flags().StringVar(&s.kafkaFormat, "sink-kafka-format", string(sink.KafkaFormatJSON),
		`Kafka message value encoding: "json", "avro", or "protobuf"`)
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryURL, "kafka-schema-registry-url", "",
		"Confluent-compatible Schema Registry URL (required for avro and protobuf)")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryUser, "kafka-schema-registry-user", "",
		"Schema Registry HTTP Basic auth username")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryPass, "kafka-schema-registry-password", "",
		"Schema Registry HTTP Basic auth password (default $PRISM_SCHEMA_REGISTRY_PASSWORD)")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryToken, "kafka-schema-registry-token", "",
		"Schema Registry Bearer token (default $PRISM_SCHEMA_REGISTRY_TOKEN)")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryCA, "kafka-schema-registry-ca", "",
		"CA certificate PEM file for Schema Registry TLS")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryCert, "kafka-schema-registry-cert", "",
		"client certificate PEM file for Schema Registry mTLS")
	cmd.Flags().StringVar(&s.kafkaSchemaRegistryKey, "kafka-schema-registry-key", "",
		"client private key PEM file for Schema Registry mTLS")
	cmd.Flags().BoolVar(&s.kafkaSchemaRegistryInsec, "kafka-schema-registry-insecure", false,
		"skip TLS certificate verification for Schema Registry")
	registerFlagCompletion(cmd, "sink-kafka-format", string(sink.KafkaFormatJSON), string(sink.KafkaFormatAvro), string(sink.KafkaFormatProtobuf))
	cmd.Flags().StringVar(&s.amqpURL, "amqp-url", "",
		"AMQP 0-9-1 broker URL, e.g. amqp://guest:guest@localhost:5672/; requires --amqp-queue (default $PRISM_AMQP_URL; credentials can come from @/path/to/file or --amqp-url-file)")
	cmd.Flags().StringVar(&s.amqpQueue, "amqp-queue", "",
		"declare this durable queue and publish records to it instead of stdout; requires --amqp-url")
	cmd.Flags().StringVar(&s.amqpExchange, "amqp-exchange", "",
		"AMQP exchange to publish to (default: the default exchange, routing by queue name)")
	cmd.Flags().StringVar(&s.amqpRoutingKey, "amqp-routing-key", "",
		"AMQP routing key (default: the queue name)")
	registerFlagCompletion(cmd, "kafka-partition-by", string(sink.PartitionContract), string(sink.PartitionTx), string(sink.PartitionRecord))
	s.sinks.register(cmd)
	s.registerStateFlags(cmd, before)
	registerSecretFlags(cmd)
}

// validate checks the stream options before anything is fetched.
//
// cmd is required: it is what tells an explicitly-set flag apart from one
// that is merely carrying its default.
func (s *streamFlags) validate(cmd *cobra.Command) error {
	if err := s.sinks.validate(cmd); err != nil {
		return err
	}
	format := strings.ToLower(s.format)
	if format != "" && format != "csv" && format != "tsv" {
		return fmt.Errorf(`invalid --format %q: want "csv" or "tsv"`, s.format)
	}
	if s.tsv && format != "" && format != "tsv" {
		return fmt.Errorf("--tsv conflicts with --format csv")
	}
	if (format != "" || s.tsv || s.csvFields != "") && s.asJSON {
		return fmt.Errorf("CSV/TSV output conflicts with --json")
	}
	if s.csvFields != "" && format == "" && !s.tsv {
		return fmt.Errorf("--csv-fields requires --format csv or --format tsv")
	}
	if cmd.Flags().Changed("since") {
		if s.from != 0 {
			return fmt.Errorf("--from and --since are mutually exclusive; pass only one")
		}
		if s.since < 0 {
			return fmt.Errorf("--since must not be negative")
		}
	}
	if cmd.Flags().Changed("until-time") && s.untilTime != "" {
		if _, err := time.Parse(time.RFC3339, s.untilTime); err != nil {
			return fmt.Errorf("--until-time must be RFC3339: %w", err)
		}
	}
	if s.untilLedger > 0 && s.untilTime != "" {
		return fmt.Errorf("--until-ledger and --until-time are mutually exclusive")
	}
	// The parallel backfill splits its range by ledger and cannot stop at a
	// close time, so a time bound there would be silently ignored.
	if s.untilTime != "" && s.backfillWorkers > 1 {
		return fmt.Errorf("--until-time cannot be combined with --backfill-workers greater than 1: the parallel backfill splits work by ledger, so bound it with --until-ledger instead")
	}
	if s.backfillWorkers < 1 {
		return fmt.Errorf("--backfill-workers must be at least 1")
	}
	if s.retryBackoff < 0 || s.retryBackoffMax < 0 {
		return fmt.Errorf("--retry-backoff and --retry-backoff-max must not be negative")
	}
	if b := s.backoff(); b.Max < b.Initial && s.retryBackoffMax > 0 {
		return fmt.Errorf("--retry-backoff-max (%s) must not be less than --retry-backoff (%s)",
			b.Max, b.Initial)
	}
	if _, _, err := s.rewindDistance(); err != nil {
		return err
	}
	strategy, err := stream.ParseGapStrategy(s.gapStrategy)
	if err != nil {
		return err
	}
	if strategy == stream.GapArchive && strings.TrimSpace(s.gapArchiveURL) == "" {
		return fmt.Errorf("--gap-strategy archive requires --archive-url")
	}
	if s.batch {
		if s.batchSize < 0 {
			return fmt.Errorf("--batch-size must not be negative")
		}
		if s.batchTimeout < 0 {
			return fmt.Errorf("--batch-timeout must not be negative")
		}
		if s.batchSize == 0 && s.batchTimeout == 0 {
			return fmt.Errorf("batching needs --batch-size or --batch-timeout above zero")
		}
	}
	if s.output == "" {
		if s.rotateSize != 0 || s.rotateInterval != 0 || s.rotateCompress || s.rotateKeep != 0 {
			return fmt.Errorf("--rotate-* flags require --output-file")
		}
	}
	if s.dlqFile != "" && s.output != "" && samePath(s.dlqFile, s.output) {
		return fmt.Errorf("--dlq-file must differ from --output-file")
	}
	if s.sinks.fileRotatePath != "" {
		if s.output != "" && samePath(s.sinks.fileRotatePath, s.output) {
			return fmt.Errorf("--sink-file-rotate must differ from --output-file")
		}
		if s.dlqFile != "" && samePath(s.sinks.fileRotatePath, s.dlqFile) {
			return fmt.Errorf("--sink-file-rotate must differ from --dlq-file")
		}
	}
	if s.dlqFile != "" && s.dlqDir != "" {
		return fmt.Errorf("--dlq-file and --dlq-dir are mutually exclusive")
	}
	if s.dlqDir != "" && s.output != "" && samePath(s.dlqDir, s.output) {
		return fmt.Errorf("--dlq-dir must differ from --output-file")
	}
	if s.sinks.auditFile != "" {
		if s.output != "" && samePath(s.sinks.auditFile, s.output) {
			return fmt.Errorf("--sink-audit must differ from --output-file")
		}
		if s.dlqFile != "" && samePath(s.sinks.auditFile, s.dlqFile) {
			return fmt.Errorf("--sink-audit must differ from --dlq-file")
		}
	}
	if s.maxRecordRetries < 0 {
		return fmt.Errorf("--max-record-retries must not be negative")
	}
	if s.maxRecordRetries > 0 && s.dlqFile == "" && s.dlqDir == "" {
		return fmt.Errorf("--max-record-retries requires --dlq-file or --dlq-dir")
	}
	if s.dedupWindow < 0 {
		return fmt.Errorf("--dedup-window must not be negative")
	}
	if s.dedupPersist < 0 {
		return fmt.Errorf("--dedup-persist must not be negative")
	}
	if cmd.Flags().Changed("dedup-persist") && s.dedupPersist > s.dedupWindow {
		return fmt.Errorf("--dedup-persist (%d) must not exceed --dedup-window (%d)", s.dedupPersist, s.dedupWindow)
	}
	if s.sampleRate < 0 || s.sampleRate > 1 {
		return fmt.Errorf("--sample-rate must be between 0.0 and 1.0")
	}
	if cmd.Flags().Changed("sample") && (s.sampleRate <= 0 || s.sampleRate > 1) {
		return fmt.Errorf("--sample must be greater than 0.0 and at most 1.0")
	}
	if s.maxRate < 0 {
		return fmt.Errorf("--max-rate must not be negative")
	}
	if s.heartbeat < 0 {
		return fmt.Errorf("--heartbeat must not be negative")
	}
	if s.heartbeat > 0 && !s.follow {
		return fmt.Errorf("--heartbeat requires --follow")
	}
	if s.statsBar && !s.follow {
		return fmt.Errorf("--stats-bar requires --follow")
	}
	if err := s.validateAggregate(cmd); err != nil {
		return err
	}
	if err := s.validateState(cmd); err != nil {
		return err
	}
	if err := s.validateStateFlags(cmd); err != nil {
		return err
	}
	if err := s.validateRuntime(); err != nil {
		return err
	}
	return s.validateBroker()
}

func (s *streamFlags) rewindDistance() (stream.RewindDistance, bool, error) {
	if s.rewind == "" {
		return stream.RewindDistance{}, false, nil
	}
	d, err := stream.ParseRewind(s.rewind)
	if err != nil {
		return stream.RewindDistance{}, false, fmt.Errorf("--rewind: %w", err)
	}
	return d, true, nil
}

// validateRuntime checks the high availability, health and drain options.
//
// A zero heartbeat or lease lifetime means "use the default", so it is
// accepted rather than rejected: the election fills the documented defaults
// in, and a caller that never set the flags gets the same behaviour as one
// that set them to their default.
func (s *streamFlags) resolvedHABackend() string {
	b := strings.ToLower(strings.TrimSpace(s.haBackend))
	if b == "" && s.haLeaseFile != "" {
		return "file"
	}
	return b
}

func (s *streamFlags) validateRuntime() error {
	switch backend := s.resolvedHABackend(); backend {
	case "":
	case "file":
		if s.haLeaseFile == "" {
			return fmt.Errorf("--ha-backend file requires --ha-lease-file")
		}
	case "postgres":
		if s.haPGDSN == "" && s.pgDSN == "" && os.Getenv(envPGDSN) == "" {
			return fmt.Errorf("--ha-backend postgres requires --ha-pg-dsn, --pg-dsn, or $%s", envPGDSN)
		}
	case "redis":
		if s.haRedisURL == "" && s.stateRedisURL == "" && os.Getenv("PRISM_STATE_REDIS_URL") == "" && len(s.stateRedisSentinels) == 0 {
			return fmt.Errorf("--ha-backend redis requires --ha-redis-url, --state-redis-url, --state-redis-sentinel, or $PRISM_STATE_REDIS_URL")
		}
	case "kubernetes":
	default:
		return fmt.Errorf(`invalid --ha-backend %q: expected one of "file", "postgres", "redis", "kubernetes"`, s.haBackend)
	}
	if s.haHeartbeat < 0 {
		return fmt.Errorf("--ha-heartbeat must not be negative")
	}
	if s.haTTL < 0 {
		return fmt.Errorf("--ha-ttl must not be negative")
	}
	if s.haStandbyPoll < 0 {
		return fmt.Errorf("--ha-standby-poll must not be negative")
	}
	if s.haHeartbeat > 0 && s.haTTL > 0 && s.haTTL < 2*s.haHeartbeat {
		// A lease that expires before the leader could renew it would be
		// handed away while the leader was still working on it.
		return fmt.Errorf("--ha-ttl must be at least twice --ha-heartbeat")
	}
	if s.healthPort < 0 || s.healthPort > 65535 {
		return fmt.Errorf("--health-port must be between 0 and 65535")
	}
	if s.drainTimeout < 0 {
		return fmt.Errorf("--drain-timeout must not be negative")
	}
	return nil
}

// samePath reports whether two paths name the same file, even when one is
// relative and the other absolute.
func samePath(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA == nil && errB == nil {
		return absA == absB
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

// validateState checks the cursor metadata options.
//
// The pruning flags only mean something when there is a file to prune, so
// they are rejected on their own rather than being silently ignored.
func (s *streamFlags) validateState(cmd *cobra.Command) error {
	// Redis-backed cursor metadata is a state store too; the pruning flags
	// are meaningful with --state-redis-url. The key defaults to
	// prism:cursor:<stream_name> and is derived later, so nothing to
	// validate here.
	if s.pruneInterval < 0 {
		return fmt.Errorf("--prune-interval must not be negative")
	}
	if s.pruneKeep < 0 {
		return fmt.Errorf("--prune-keep must not be negative")
	}
	if s.pruneMaxAge < 0 {
		return fmt.Errorf("--prune-max-age must not be negative")
	}
	if s.checkpointInterval < 0 {
		return fmt.Errorf("--checkpoint-interval must not be negative")
	}
	switch s.state.checkpointMode {
	case "", stream.CheckpointModeRecord, stream.CheckpointModePage, stream.CheckpointModeLedger:
	default:
		return fmt.Errorf(`--checkpoint must be "page", "ledger" or "record", not %q`, s.state.checkpointMode)
	}
	if s.checkpointBatch < 0 {
		return fmt.Errorf("--checkpoint-batch must not be negative")
	}
	if err := s.validateStateEncryption(cmd); err != nil {
		return err
	}
	if s.stateFile != "" || s.stateRedisURL != "" {
		return nil
	}
	if s.resume {
		return fmt.Errorf("--resume requires --state-file")
	}
	for _, name := range []string{"prune-interval", "prune-keep", "prune-max-age"} {
		if cmd.Flags().Changed(name) {
			return fmt.Errorf("--%s requires --state-file", name)
		}
	}
	return nil
}

// validateStateEncryption checks the state file encryption options.
//
// The key comes from exactly one place, so asking for two of them is an
// error rather than a silently ignored flag: an operator who believes the
// file is encrypted with a passphrase must never end up with a file that is
// encrypted with something else.
func (s *streamFlags) validateStateEncryption(cmd *cobra.Command) error {
	sources := 0
	if s.statePassphraseEnv != "" {
		sources++
	}
	if s.statePassphraseFile != "" {
		sources++
	}
	if s.stateKMSKeyID == "" {
		s.stateKMSKeyID = s.kmsKeyID
	}
	if s.stateKMSProvider != "" {
		sources++
	}
	if sources > 1 {
		return fmt.Errorf("only one of --state-passphrase-env, --state-passphrase-file and --state-kms-provider may be given")
	}
	if s.stateKMSKeyID == "" {
		s.stateKMSKeyID = s.kmsKeyID
	}
	if s.stateKMSProvider != "" {
		provider := strings.ToLower(s.stateKMSProvider)
		if provider != "aws" && provider != "gcp" {
			return fmt.Errorf(`invalid --state-kms-provider %q: want "aws" or "gcp"`, s.stateKMSProvider)
		}
		if s.stateKMSKeyID == "" {
			return fmt.Errorf("--state-kms-provider requires --state-kms-key-id")
		}
	} else if s.stateKMSKeyID != "" {
		return fmt.Errorf("--state-kms-key-id requires --state-kms-provider")
	}
	if s.stateKMSRegion != "" && s.stateKMSProvider == "" {
		return fmt.Errorf("--state-kms-region requires --state-kms-provider")
	}
	if s.stateKMSEndpoint != "" && s.stateKMSProvider == "" {
		return fmt.Errorf("--state-kms-endpoint requires --state-kms-provider")
	}
	if s.stateKMSTokenEnv != "" && cmd.Flags().Changed("state-kms-token-env") && s.stateKMSProvider == "" {
		return fmt.Errorf("--state-kms-token-env requires --state-kms-provider")
	}

	if s.stateFile != "" {
		return nil
	}
	for _, name := range []string{
		"state-passphrase-env",
		"state-passphrase-file",
		"state-kms-provider",
		"state-kms-key-id",
		"state-kms-region",
		"state-kms-endpoint",
		"state-kms-token-env",
		"state-allow-rewind",
	} {
		if cmd.Flags().Changed(name) {
			return fmt.Errorf("--%s requires --state-file", name)
		}
	}
	return nil
}

// newSink builds the output sink implied by the flags.
//
// With --output-file the chosen format is built on top of a rotating writer,
// so every streaming command supports rotation without its own plumbing. When
// --dlq-file is set the result is wrapped in a dead letter queue, so malformed
// records and delivery failures are recorded instead of ending the stream.
// When --batch is set the result is wrapped in a batcher that flushes into the
// underlying sink, so rotation still sees whole batches.
func (s *streamFlags) newSink(
	w io.Writer,
	diagnostics io.Writer,
	colorMode string,
	onBatchError func(error),
	onDeadLetter func(sink.DLQEntry),
) (stream.Sink, error) {
	if s.dryRun {
		return sink.NewDryRunSink(diagnostics), nil
	}
	build := func(out io.Writer) stream.Sink {
		format := strings.ToLower(s.format)
		if s.tsv {
			format = "tsv"
		}
		if format == "csv" || format == "tsv" {
			fields := []string(nil)
			if s.csvFields != "" {
				fields = strings.Split(s.csvFields, ",")
			}
			csv, err := sink.NewCSVSink(out, sink.CSVOptions{Fields: fields, Delimiter: map[bool]rune{true: '\t', false: ','}[format == "tsv"]})
			if err != nil {
				return errorSink{err: err}
			}
			return csv
		}
		if s.asJSON {
			return sink.NewNDJSON(out, !s.raw)
		}
		return sink.NewHuman(out, lensformat.PaletteFor(out, colorMode), s.compact || s.raw)
	}

	var out stream.Sink
	switch {
	case s.kafkaTopic != "":
		k, err := s.newKafkaSink()
		if err != nil {
			return nil, err
		}
		out = k
	case s.amqpQueue != "":
		a, err := s.newAMQPSink()
		if err != nil {
			return nil, err
		}
		out = a
	case s.output == "":
		out = build(w)
	default:
		rotator, err := sink.NewFileRotator(s.output, build, sink.RotatorOptions{
			MaxSize:    s.rotateSize,
			MaxAge:     s.rotateInterval,
			MaxBackups: s.rotateKeep,
			Compress:   s.rotateCompress,
		})
		if err != nil {
			return nil, err
		}
		out = rotator
	}

	base := out
	out, err := s.sinks.addTo(base, !s.raw, onBatchError)
	if err != nil {
		closeSink(base)
		return nil, err
	}

	var dlq *sink.DLQ
	if s.dlqFile != "" || s.dlqDir != "" {
		var writer io.Writer
		var closeWriter bool
		if s.dlqFile != "" {
			file, err := os.OpenFile(s.dlqFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				closeSink(out)
				return nil, fmt.Errorf("opening dead letter queue: %w", err)
			}
			writer, closeWriter = file, true
		}

		opts := sink.DLQOptions{
			MaxRecordRetries: s.maxRecordRetries,
			CloseWriter:      closeWriter,
			OnDeadLetter:     onDeadLetter,
			Directory:        s.dlqDir,
		}
		if s.dlqDir != "" {
			// A per-record queue is meant to survive transient outages, so it
			// retries by default even when --max-record-retries was not given.
			if opts.MaxRecordRetries == 0 {
				opts.MaxRecordRetries = sink.DefaultDLQRetries
			}
			opts.RetryBackoff = 100 * time.Millisecond
			opts.MaxRetryBackoff = 5 * time.Second
		}

		dlq, err = sink.NewDLQ(out, writer, opts)
		if err != nil {
			if closer, ok := writer.(io.Closer); ok {
				_ = closer.Close()
			}
			closeSink(out)
			return nil, err
		}
		out = dlq
	}

	if !s.batch {
		return out, nil
	}

	batcher := stream.NewBatcher(out, stream.BatcherOptions{
		MaxRecords: s.batchSize,
		MaxDelay:   s.batchTimeout,
		OnError: func(err error) {
			if s.sinks.metrics != nil {
				s.sinks.metrics.RecordError("sink")
			}
			onBatchError(err)
		},
	})
	if dlq == nil {
		// Batcher.Close flushes and stops its timer, but it does not close
		// what it wraps: a broker connection underneath the batcher would
		// outlive its last publish without this pairing.
		if closer, ok := out.(io.Closer); ok {
			return &closingSink{
				Sink: batcher,
				closeFn: func() error {
					return errors.Join(batcher.Close(), closer.Close())
				},
			}, nil
		}
		return batcher, nil
	}
	// Batcher.Close stops its timer and flushes, but it does not close what it
	// wraps. Without this pairing, a batched run would leave the dead letter
	// file open and its last buffer unflushed.
	return &closingSink{
		Sink: batcher,
		closeFn: func() error {
			return errors.Join(batcher.Close(), dlq.Close())
		},
	}, nil
}

type errorSink struct{ err error }

func (s errorSink) Emit(stream.Record) error { return s.err }
func (s errorSink) Flush() error             { return s.err }

// dryRunFilter reports records rejected before they reach DryRunSink, making
// filter validation observable without enabling any configured delivery sink.
type dryRunFilter struct {
	next        stream.RecordFilter
	diagnostics io.Writer
}

func (f dryRunFilter) Match(record stream.Record) (bool, error) {
	matched, err := f.next.Match(record)
	if err != nil {
		return false, err
	}
	if !matched {
		_, _ = fmt.Fprintf(f.diagnostics, "dry-run: reject id=%s ledger=%d kind=%s\n", record.ID, record.Sequence, record.Kind)
	}
	return matched, nil
}

// closingSink gives a wrapper without its own Close a teardown path. It is how
// a sink chain tells runStream that there is more to release than the outermost
// Batcher knows about.
type closingSink struct {
	stream.Sink
	closeFn func() error
}

// Close runs the teardown registered by the code that built the chain.
func (c *closingSink) Close() error { return c.closeFn() }

// QueueDepth forwards the buffered-record count of the wrapped sink, so a
// metrics collector outside the chain can still report the batch backlog.
func (c *closingSink) QueueDepth() int {
	if reporter, ok := c.Sink.(interface{ QueueDepth() int }); ok {
		return reporter.QueueDepth()
	}
	return 0
}

// closeSink releases a sink that was built before a later construction step
// failed, so a validation error cannot leak an open file.
func closeSink(s stream.Sink) {
	if closer, ok := s.(io.Closer); ok {
		_ = closer.Close()
	}
}

// options builds the tailer options implied by the flags.
// backoff is the retry schedule for failed RPC calls: --retry-backoff,
// doubled after each consecutive failure up to --retry-backoff-max, with
// full jitter so several instances do not retry in lockstep. Unset values
// leave the zero Backoff, which the tailer replaces with its default.
func (s *streamFlags) backoff() stream.Backoff {
	if s.retryBackoff <= 0 && s.retryBackoffMax <= 0 {
		return stream.Backoff{}
	}
	b := stream.DefaultBackoff()
	if s.retryBackoff > 0 {
		b.Initial = s.retryBackoff
	}
	if s.retryBackoffMax > 0 {
		b.Max = s.retryBackoffMax
	}
	return b
}

func (s *streamFlags) options(stderr io.Writer, quiet bool) (stream.Options, error) {
	strategy, err := stream.ParseGapStrategy(s.gapStrategy)
	if err != nil {
		return stream.Options{}, err
	}
	var untilTime time.Time
	if s.untilTime != "" {
		untilTime, err = time.Parse(time.RFC3339, s.untilTime)
		if err != nil {
			return stream.Options{}, fmt.Errorf("--until-time must be RFC3339: %w", err)
		}
	}
	var archive *stream.ArchiveGapRecoveryProvider
	if strategy == stream.GapArchive {
		archive = stream.NewArchiveGapRecoveryProvider(s.gapArchiveURL)
		if s.gapArchiveMode == "events" {
			archive.UseEventRecords()
		}
	}

	// Determine effective quiet mode: flag overrides the quiet parameter.
	effectiveQuiet := s.quiet || quiet

	// verbosity check helper: returns true if the given level should be shown
	// given the effective verbosity level (higher numeric = more verbose).
	showAtLeast := func(level int, minimum int) bool {
		if effectiveQuiet {
			return false
		}
		return level >= minimum
	}

	opts := stream.Options{
		Follow:       s.follow,
		Limit:        s.limit,
		Filter:       s.filter,
		UntilLedger:  s.untilLedger,
		UntilTime:    untilTime,
		PollInterval: s.poll,
		MaxRetries:   s.retries,
		Backoff:      s.backoff(),
		// DrainTimeout bounds the final flush, so a sink that cannot be
		// written does not hold the process past the grace period an
		// orchestrator gives it.
		DrainTimeout: s.drainTimeout,
		// Adaptive switches the follow loop to the adaptive poller. Its bounds
		// stay zero so the tailer fills the documented defaults in; the CLI
		// keeps its flag surface to one switch.
		Adaptive:           s.adaptive,
		GapStrategy:        strategy,
		MaxGapRecoveries:   s.maxGapRecoveries,
		GapArchive:         archive,
		CheckpointMode:     s.state.checkpointMode,
		CheckpointInterval: s.checkpointInterval,
		CheckpointBatch:    s.checkpointBatch,
		OnRetry: func(attempt int, delay time.Duration, err error) {
			if s.sinks.metrics != nil {
				s.sinks.metrics.RecordError("rpc")
			}
			if showAtLeast(attempt, s.verbosity) {
				// Reconnection is reported on stderr so it never contaminates a
				// piped NDJSON stream, and so a stalled tail explains itself
				// rather than appearing to hang.
				fmt.Fprintf(stderr, "prism: RPC call failed (%v); retrying in %s (attempt %d)\n",
					err, delay.Round(time.Millisecond), attempt)
			}
		},
		OnGap: func(event stream.GapEvent) {
			if s.sinks.metrics != nil {
				s.sinks.metrics.RecordError("gap")
			}
			if showAtLeast(1, s.verbosity) && event.Recovered {
				fmt.Fprintf(stderr,
					"prism: %v; recovering by resuming at ledger %d\n",
					event.Gap, event.Gap.Oldest)
			}
		},
	}
	if err := opts.Validate(); err != nil {
		return stream.Options{}, err
	}
	return opts, nil
}

// resolveSince converts the --since window into an approximate start ledger
// against the server's reported head. It returns zero when --since was not
// passed, leaving the caller to apply its own default: --from, a recorded
// cursor, or the server's head.
//
// The window is resolved against the head at the moment of the call, so the
// ledger it names is genuinely "that long ago" rather than that long ago
// whenever the stream happened to start.
func (s *streamFlags) resolveSince(cmd *cobra.Command, client rpc.Client, stderr io.Writer) (uint32, error) {
	if !cmd.Flags().Changed("since") {
		return 0, nil
	}
	latest, err := latestLedger(cmd.Context(), client)
	if err != nil {
		return 0, err
	}
	start := stream.StartLedgerForWindow(latest, s.since)
	// The resolution is informational and approximate by design, so say
	// so on stderr, where it never contaminates a piped --json stream.
	fmt.Fprintf(stderr, "prism: --since %s resolves to start ledger %d (head %d, assuming a %s ledger cadence)\n",
		s.since, start, latest, stream.RoughLedgerCloseInterval)
	return start, nil
}

func newEventsCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		sf               streamFlags
		contractIDs      []string
		assets           []string
		includeFeeEvents bool
		topics           []string
		eventTypes       []string
		filterExpr       string
		topicRegex       []string
		contractsFile    string
		specPath         string
		watchlistFile    string
	)

	sf.gapArchiveMode = "events"

	cmd := &cobra.Command{
		Use:   "events",
		Short: "Stream Soroban contract events",
		Long: `Stream Soroban contract events, decoded as they arrive.

Without --follow this drains what the server already has and exits, which is
useful in a pipeline. With --follow it keeps going, reconnecting through
dropped connections without losing or repeating events.

Topic filters are evaluated by the server and use its wildcard syntax: "*"
matches exactly one segment, and "**" matches zero or more and must come
last. The semantics are identical to ` + "`stellar events --topic`" + `.

Use --filter-expr for client-side predicates over decoded values and topics,
or --topic-regex for regular expressions over decoded topic symbols and
strings. --watchlist reads contract IDs from a file and reloads it whenever it
changes, so contracts can be added or removed without restarting a --follow
stream; addresses beyond the RPC limit of five are queried in coordinated
groups.

Events are retained by RPC for roughly 24 hours, so --from cannot reach
further back than that. If the stream ever falls behind that window, prism
reports the missed ledger range and exits 2 rather than skipping silently.

Bound a run with --until-ledger (alias --to-ledger) or --until-time (alias
--until, RFC3339). Both bounds are inclusive: events in the bound ledger, or
in a ledger that closed exactly at the bound time, are emitted, and the first
event past the bound ends the run. Prism exits 0 once the range is exhausted.
Without --follow, if the network has not reached the bound yet, it prints how
far it got and exits 2, so a script can tell a finished range from one to
retry later; with --follow it waits for the bound instead.

With --pg-dsn the position is committed to PostgreSQL after every record, so
an interrupted run resumes where it stopped instead of starting over.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.`,
		Example: `  # Follow one contract
  prism events --contract CBGSB... --follow

  # Filter by topic, taking the last 20 and exiting
  prism events --contract CBGSB... --topic 'AAAAAQ==,*' --limit 20

  # NDJSON into jq
  prism events --contract CBGSB... --follow --json | jq -r '.contract'

  # Backfill a closed range: ledgers 100 to 200 inclusive, then exit 0
  prism events --contract CBGSB... --from 100 --to-ledger 200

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
  prism events --contract CBGSB... --rewind 500 --follow`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := sf.validate(cmd); err != nil {
				return err
			}
			if len(assets) > 0 {
				passphrase, err := rpc.ExpectedPassphrase(g.network)
				if err != nil {
					return err
				}
				seenContracts := make(map[string]struct{}, len(contractIDs))
				for _, id := range contractIDs {
					seenContracts[id] = struct{}{}
				}
				for _, assetSpec := range assets {
					sacID, err := stream.AssetContractID(assetSpec, passphrase)
					if err != nil {
						return fmt.Errorf("--asset %q: %w", assetSpec, err)
					}
					if _, exists := seenContracts[sacID]; !exists {
						seenContracts[sacID] = struct{}{}
						contractIDs = append(contractIDs, sacID)
					}
				}
			}
			filters := stream.FilterSet{}
			if filterExpr != "" {
				compiled, err := stream.CompileExpression(filterExpr)
				if err != nil {
					return err
				}
				filters = append(filters, compiled)
			}
			if len(topicRegex) > 0 {
				compiled, err := stream.CompileTopicRegexFilter(topicRegex)
				if err != nil {
					return err
				}
				filters = append(filters, compiled)
			}
			watchPath, err := resolveWatchlistFlag(watchlistFile, contractsFile)
			if err != nil {
				return err
			}
			var watchlist *stream.WatchlistFilter
			if watchPath != "" {
				if len(contractIDs) != 0 {
					return fmt.Errorf("--contract cannot be combined with --watchlist")
				}
				watchlist, err = stream.NewWatchlistFilter(watchPath)
				if err != nil {
					return err
				}
				watchlist.OnChange(func(change stream.WatchlistChange) {
					if !sf.quiet {
						logWatchlistChange(stderr, watchPath, change)
					}
				})
				watchCtx, cancelWatch := context.WithCancel(cmd.Context())
				defer cancelWatch()
				if err := watchlist.Start(watchCtx); err != nil {
					return err
				}
				go func() {
					for err := range watchlist.Errors() {
						fmt.Fprintf(stderr, "prism: %v; keeping the previous watchlist\n", err)
					}
				}()
				if !sf.quiet {
					fmt.Fprintf(stderr, "prism: watching %d contracts from %s (hot-reload enabled)\n", watchlist.Len(), watchPath)
				}
				// The RPC filter already narrows each request to the active
				// set; the client-side filter additionally drops records from
				// a contract removed after its page was fetched, so a removal
				// takes effect on the very next record.
				filters = append(filters, watchlist)
			}
			if len(sf.excludeTopics) > 0 || len(sf.excludeContracts) > 0 {
				blacklist, err := stream.NewBlacklistFilter(sf.excludeTopics, sf.excludeContracts)
				if err != nil {
					return err
				}
				filters = append(filters, blacklist)
			}
			if len(filters) > 0 {
				sf.filter = filters
			}

			var localSpec *contractSpec
			specContract := ""
			if specPath != "" {
				if sf.decodeSpec {
					return fmt.Errorf("--spec and --decode-spec cannot be combined; choose a local spec or an RPC lookup")
				}
				if len(contractIDs) == 1 {
					specContract = contractIDs[0]
				} else if len(contractIDs) > 1 {
					return fmt.Errorf("--spec supports at most one --contract; decoding locally needs an unambiguous contract")
				}
				var err error
				localSpec, err = loadContractSpec(specPath, specContract)
				if err != nil {
					return err
				}
			}

			client, closeClient, err := openClient(g, stderr)
			if err != nil {
				return err
			}
			defer closeClient()

			sf.stateKey = eventsStateKey(contractIDs, topics, eventTypes,
				filterPart("exclude-contract", sf.excludeContracts),
				filterPart("exclude-topic", sf.excludeTopics),
				filterPart("include-fee-events", func() []string {
					if includeFeeEvents {
						return []string{"true"}
					}
					return nil
				}()))

			newSource := func(startLedger uint32) (stream.Source, error) {
				query := stream.EventQuery{
					ContractIDs:      contractIDs,
					Topics:           topics,
					EventTypes:       eventTypes,
					StartLedger:      startLedger,
					PageLimit:        sf.pageSize,
					IncludeFeeEvents: includeFeeEvents,
				}
				if watchlist != nil {
					query.Watchlist = watchlist
				}
				var src stream.Source
				src, err := stream.NewEventSource(client, query)
				if err != nil {
					return nil, err
				}
				if sf.sampleRate > 0 || sf.maxRate > 0 {
					src = stream.NewSampleFilter(src, sf.sampleRate, sf.maxRate)
				}
				if len(sf.excludeTopics) > 0 || len(sf.excludeContracts) > 0 {
					src, err = stream.NewExcludeFilter(src, sf.excludeTopics, sf.excludeContracts)
					if err != nil {
						return nil, err
					}
				}
				if localSpec != nil {
					return localSpecDecoder(src, localSpec, specContract)
				}
				return src, nil
			}

			// The key names this exact query: same filters, same stream, and
			// therefore the same durable position on a later run.
			parts := []string{fromKeyPart(sf.from)}
			for _, c := range contractIDs {
				parts = append(parts, "contract="+c)
			}
			for _, topic := range topics {
				parts = append(parts, "topic="+topic)
			}
			for _, et := range eventTypes {
				parts = append(parts, "type="+et)
			}
			if includeFeeEvents {
				parts = append(parts, "include-fee-events=true")
			}
			sf.derivedKey = cursorKey(cmd.Name(), parts...)

			return runStream(cmd, client, newSource, sf.from, &sf, g, stdout, stderr)
		},
	}

	cmd.Flags().StringSliceVar(&contractIDs, "contract", nil,
		"contract ID to watch; repeatable, up to 5")
	cmd.Flags().StringSliceVar(&assets, "asset", nil,
		"Stellar asset to watch as CODE:ISSUER or native; resolves the SAC contract ID offline and filters on it")
	cmd.Flags().BoolVar(&includeFeeEvents, "include-fee-events", false,
		"include CAP-67 transaction-level fee events (off by default)")
	// StringArray, not StringSlice: a comma separates segments *within* one
	// topic filter, so comma-splitting the flag would turn a single
	// two-segment filter into two unrelated single-segment ones.
	cmd.Flags().StringArrayVar(&topics, "topic", nil,
		`topic filter as comma-separated base64 ScVals, with "*" and "**" wildcards; repeatable, up to 5`)
	cmd.Flags().StringSliceVar(&eventTypes, "type", nil,
		"event type to include: contract, system or diagnostic (default: all)")
	cmd.Flags().StringVar(&filterExpr, "filter-expr", "", "client-side boolean expression evaluated against decoded event payloads")
	cmd.Flags().StringArrayVar(&topicRegex, "topic-regex", nil, "client-side topic rule as segment-index:regexp; repeatable and all rules must match")
	cmd.Flags().BoolVar(&sf.decodeSpec, "decode-spec", false,
		"resolve each contract's ABI through RPC and render events with their declared field names (falls back to the wire shape when no spec is published)")
	cmd.Flags().StringVar(&watchlistFile, "watchlist", "",
		"read contract IDs from this file (one per line, # comments allowed) and hot-reload it while streaming; lifts the 5-contract limit")
	cmd.Flags().StringVar(&contractsFile, "contracts-file", "", "alias for --watchlist")
	cmd.Flags().StringVar(&specPath, "spec", "",
		"decode matching events with a local contract spec (.wasm or .json) instead of an RPC lookup")
	// StringArray, not StringSlice: a comma separates segment *patterns*
	// within one filter, which StringSlice's comma-splitting would destroy.
	cmd.Flags().StringArrayVar(&sf.topicPatterns, "topic-pattern", nil,
		`client-side topic pattern over decoded topics: exact text, "transfer*", "[transfer, *]", "*", "**", "prefix:TEXT", "re:REGEX", or "*" and "?" globs; repeatable`)
	cmd.Flags().StringArrayVar(&sf.excludeTopics, "exclude-topic", nil,
		"topic to exclude: base64 ScVal or symbol string (e.g., 'transfer'); repeatable")
	cmd.Flags().StringSliceVar(&sf.excludeContracts, "exclude-contract", nil,
		"contract ID to exclude; repeatable")
	cmd.Flags().BoolVar(&sf.aggregate, "aggregate", false,
		"print rolling throughput (event count, events/sec, unique senders) over a sliding --window instead of each event")
	cmd.Flags().DurationVar(&sf.aggregateWindow, "window", time.Minute,
		"sliding window length for --aggregate (e.g. 30s, 1m, 5m)")
	cmd.Flags().DurationVar(&sf.aggregateEvery, "aggregate-interval", 10*time.Second,
		"how often --aggregate prints a window summary")
	cmd.Flags().StringVar(&sf.fanoutDir, "fanout-dir", "",
		"write each watched contract's events to its own NDJSON file in this directory, in addition to the main output")
	cmd.Flags().IntVar(&sf.dedupWindow, "dedup-window", stream.DefaultDedupWindow,
		"drop re-polled duplicate events, remembering this many recent fingerprints (default 10000; 0 disables)")
	cmd.Flags().IntVar(&sf.dedupPersist, "dedup-persist", stream.DefaultDedupPersist,
		"save this many of the most recent --dedup-window fingerprints with each --state-file checkpoint, so a restart or failover does not re-emit them (0 disables)")
	cmd.Flags().Float64Var(&sf.sampleRate, "sample-rate", 0,
		"fraction of matching events to emit deterministically (0.0 to 1.0; 0 disables)")
	cmd.Flags().Float64Var(&sf.maxRate, "max-rate", 0,
		"maximum events per second to emit (0 disables)")
	sf.register(cmd, stream.DefaultPageLimit)
	registerFlagCompletion(cmd, "type", "contract", "system", "diagnostic")
	registerFlagCompletion(cmd, "gap-strategy", string(stream.GapFail), string(stream.GapResume), string(stream.GapArchive))

	return cmd
}

func newLedgersCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var sf streamFlags
	var consensus bool
	var expected []string

	cmd := &cobra.Command{
		Use:   "ledgers",
		Short: "Stream ledger close metadata",
		Long: `Stream ledger close metadata as ledgers close.

Ledger metadata is large, so --compact is often what you want when watching
for liveness rather than reading contents.

With --pg-dsn the position is committed to PostgreSQL as the stream advances,
so an interrupted run resumes where it stopped.

With --state-file the position reached is recorded after every page, and a
background pruner keeps that file from growing without bound. Add --resume to
start the next run where the last one stopped.`,
		Example: `  prism ledgers --follow --compact
  prism ledgers --from 1234567 --limit 5 --json`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(expected) > 0 && !consensus {
				return fmt.Errorf("--expected-validator requires --consensus")
			}
			if consensus && sf.backfillWorkers > 1 {
				return fmt.Errorf("--consensus requires --backfill-workers 1 for consecutive close deltas")
			}
			if err := sf.validate(cmd); err != nil {
				return err
			}

			client, closeClient, err := openClient(g, stderr)
			if err != nil {
				return err
			}
			defer closeClient()

			sf.stateKey = "ledgers"

			newSource := func(startLedger uint32) (stream.Source, error) {
				return stream.NewLedgerSource(client, stream.LedgerQuery{
					StartLedger:        startLedger,
					PageLimit:          sf.pageSize,
					Consensus:          consensus,
					ExpectedValidators: expected,
				}), nil
			}
			sf.derivedKey = cursorKey(cmd.Name(), fromKeyPart(sf.from))
			return runStream(cmd, client, newSource, sf.from, &sf, g, stdout, stderr)
		},
	}

	cmd.Flags().BoolVar(&consensus, "consensus", false, "extract signed consensus value and close delta diagnostics (headers do not prove quorum health)")
	cmd.Flags().StringSliceVar(&expected, "expected-validator", nil, "expected value signer address; repeatable, requires --consensus")
	sf.register(cmd, stream.DefaultLedgerPageLimit)
	registerFlagCompletion(cmd, "gap-strategy", string(stream.GapFail), string(stream.GapResume), string(stream.GapArchive))
	return cmd
}

// versionInfoProber is implemented by multi-endpoint pools so startup version
// detection calls getVersionInfo once per configured endpoint.
type versionInfoProber interface {
	ProbeVersionInfo(ctx context.Context) []rpc.EndpointVersionInfo
}

// probeStartupVersionInfo queries getVersionInfo once per endpoint at startup,
// logs the RPC, captive-core, and protocol versions at info level, and warns
// (or fails under --strict-protocol) when an endpoint reports a protocol newer
// than rpc.SupportedProtocols.Max.
func probeStartupVersionInfo(
	ctx context.Context,
	client rpc.Client,
	g *globalFlags,
	quiet bool,
	stderr io.Writer,
) (*stream.RPCVersionInfo, error) {
	var results []rpc.EndpointVersionInfo
	switch c := client.(type) {
	case versionInfoProber:
		results = c.ProbeVersionInfo(ctx)
	case rpc.VersionInfoClient:
		endpoint := rpc.DefaultURL
		if urls := rpc.ResolveURLs(g.rpcURLs); len(urls) > 0 {
			endpoint = urls[0]
		}
		info, err := c.GetVersionInfo(ctx)
		results = []rpc.EndpointVersionInfo{{
			Endpoint: endpoint,
			Info:     info,
			Err:      err,
		}}
	default:
		return nil, nil
	}

	var primary *stream.RPCVersionInfo
	for _, res := range results {
		endpoint := RedactURL(res.Endpoint)
		if res.Err != nil {
			if !quiet {
				fmt.Fprintf(stderr, "prism: warn: getVersionInfo failed for %s: %v\n", endpoint, res.Err)
			}
			continue
		}
		if primary == nil {
			primary = &stream.RPCVersionInfo{
				RPCVersion:         res.Info.Version,
				CaptiveCoreVersion: res.Info.CaptiveCoreVersion,
				ProtocolVersion:    res.Info.ProtocolVersion,
			}
		}
		if !quiet {
			fmt.Fprintf(stderr, "prism: info: rpc endpoint=%s version=%s captive_core=%s protocol=%d\n",
				endpoint, res.Info.Version, res.Info.CaptiveCoreVersion, res.Info.ProtocolVersion)
		}
		if res.Info.ProtocolVersion > rpc.SupportedProtocols.Max {
			if g.strictProtocol {
				return nil, fmt.Errorf("strict protocol check failed for %s: %w", endpoint, rpc.CheckProtocolVersion(res.Info.ProtocolVersion))
			}
			fmt.Fprintf(stderr, "prism: warning: %s: %v; XDR decoding may fail\n",
				endpoint, rpc.CheckProtocolVersion(res.Info.ProtocolVersion))
		}
	}
	return primary, nil
}

// sourceFactory builds an independent source positioned at a ledger.
type sourceFactory = stream.SourceFactory

// runStream wires a source to a sink and runs the tailer until it finishes or
// the operator interrupts it. When backfill workers are configured it drains
// the historical range concurrently before following live records.
//
// from is the ledger the operator asked for, or zero when they did not ask
// for one. A zero means "start at the server's head", unless a recorded
// cursor says otherwise.
func runStream(
	cmd *cobra.Command,
	client rpc.Client,
	newSource sourceFactory,
	from uint32,
	sf *streamFlags,
	g *globalFlags,
	stdout, stderr io.Writer,
) (err error) {
	if err := sf.validate(cmd); err != nil {
		return err
	}
	streamKey := sf.derivedKey
	if sf.pgCursorKey != "" {
		streamKey = sf.pgCursorKey
	}
	if sf.sinks.timescaleCursorKey == "" {
		// The transactional cursor row is keyed like the other durable state
		// so two streams sharing a database never overwrite each other.
		sf.sinks.timescaleCursorKey = streamKey
	}
	if sf.sinks.timescaleTransactional && sf.resolvedHABackend() == "postgres" {
		// Fence the commit inside the same PostgreSQL transaction when the HA
		// lease lives in PostgreSQL. Other HA backends still get the
		// pre-commit leadership check, but cannot share the transaction.
		sf.sinks.timescaleLeaseTable = sf.haPGTable
		if sf.sinks.timescaleLeaseTable == "" {
			sf.sinks.timescaleLeaseTable = stream.DefaultPGLeaseTable
		}
		sf.sinks.timescaleLeaseName = sf.haLeaseName
		if sf.sinks.timescaleLeaseName == "" {
			sf.sinks.timescaleLeaseName = stream.DefaultPGLeaseName
		}
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer func() {
		if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
			err = cause
		}
	}()
	// Diagnostics come from more than one goroutine: the stream reports
	// retries and gaps, and the background cursor pruner reports what it
	// compacted. The writer is serialised so those lines cannot interleave
	// and so a test's stderr buffer cannot race.
	stderr = newSyncWriter(stderr)

	if !g.skipNetworkCheck {
		networkClient, ok := client.(rpc.NetworkClient)
		if ok {
			if err := rpc.ValidateNetwork(ctx, networkClient, g.network); err != nil {
				return err
			}
		}
	}

	rpcInfo, err := probeStartupVersionInfo(ctx, client, g, sf.quiet, stderr)
	if err != nil {
		return err
	}

	if g.dryRun {
		return runDryRunCheck(ctx, cmd, client, sf, g, stdout, stderr)
	}

	// --stats reports what the run did as the command exits. The reporter
	// holds no goroutine and no timer: the phases feed it as they finish,
	// and this deferred call — registered before every teardown below, so
	// it runs last — prints the line after the drain, the cursor commit
	// and the sink close. It prints nothing when the flag was not passed,
	// or when the run failed before it started fetching.
	var dedupOut *stream.DedupSink
	// drainAbandoned records that the drain overran --drain-timeout and was
	// left to its goroutine. The deferred report then skips the dedup sink
	// — that goroutine may still be emitting through it — because the body
	// already folded a snapshot taken before the goroutine started.
	drainAbandoned := false
	summary := newRunStats(sf.stats)
	defer func() {
		if !drainAbandoned {
			summary.addDuplicates(dedupDropped(dedupOut))
		}
		summary.report(stderr)
	}()

	// Ctrl-C ends the stream cleanly rather than killing it mid-record, so a
	// partially written line never reaches a downstream consumer. The signal
	// stops the fetching; the drain at the end of the run flushes what is
	// left and commits the final cursor before the process goes away.
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		select {
		case <-signals:
			fmt.Fprintf(stderr, "prism: interrupted; draining for up to %s\n", sf.drainTimeout)
			cancel(nil)
		case <-ctx.Done():
		}
	}()

	// A rewind moves the start point back, so the records in between are
	// processed again. It is measured from the start the command resolved,
	// which is --from when given and the server's head otherwise.
	distance, hasRewind, err := sf.rewindDistance()
	if err != nil {
		return err
	}
	if hasRewind {
		target, err := distance.Target(from)
		if err != nil {
			return fmt.Errorf("--rewind: %w", err)
		}
		if !sf.quiet {
			fmt.Fprintf(stderr, "prism: rewinding %d ledgers back to ledger %d\n",
				target.Back, target.Ledger)
		}
		from = target.Ledger
	}

	if g.metricsPort < 0 || g.metricsPort > 65535 {
		return fmt.Errorf("--metrics-port must be between 0 and 65535")
	}
	if g.metricsPort > 0 && sf.sinks.metricsAddr == "" {
		sf.sinks.metricsAddr = fmt.Sprintf("127.0.0.1:%d", g.metricsPort)
	}

	sf.sinks.otelMetrics = g.otelMetricsSink

	outputWriter := stdout
	if sf.output == "" && !sf.asJSON && strings.ToLower(sf.format) != "csv" && strings.ToLower(sf.format) != "tsv" {
		mode, parseErr := parseColorMode(g.color)
		if parseErr != nil {
			return parseErr
		}
		outputWriter, err = NewHighlightWriter(stdout, g.highlightRegex, mode)
		if err != nil {
			return fmt.Errorf("invalid --highlight-regex: %w", err)
		}
	}

	var out stream.Sink
	if sf.aggregate {
		// Aggregation replaces per-event output with periodic window
		// summaries; the sink owns the ticker and prints a final summary
		// when it is closed.
		out = newWindowAggregateSink(outputWriter, sf.aggregateWindow, sf.aggregateEvery, sf.asJSON, nil)
	} else {
		out, err = sf.newSink(outputWriter, stderr, g.color, func(err error) {
			fmt.Fprintf(stderr, "prism: batch flush failed: %v\n", err)
		}, func(entry sink.DLQEntry) {
			record := "-"
			if entry.Record != nil {
				record = entry.Record.ID
			}
			fmt.Fprintf(stderr, "prism: dead-lettered record %s (%s): %s\n",
				record, entry.Stage, entry.Error)
		})
		if err != nil {
			return err
		}
	}
	if sf.decodeSpec {
		specOut, specErr := newSpecDecodeSink(out, client)
		if specErr != nil {
			closeSink(out)
			return specErr
		}
		out = specOut
	}
	if g.otelMetricsSink != nil {
		out = &otelMetricsSinkWrapper{Sink: out, metrics: g.otelMetricsSink}
	}
	alertEngine, alertErr := sf.sinks.buildAlertEngine(func(deliveryErr error) {
		if sf.sinks.metrics != nil {
			sf.sinks.metrics.RecordError("alert")
		}
		if !sf.quiet {
			fmt.Fprintf(stderr, "prism: alert delivery failed: %v\n", deliveryErr)
		}
	})
	if alertErr != nil {
		closeSink(out)
		return alertErr
	}
	if alertEngine != nil {
		out = &alertEvalSink{next: out, engine: alertEngine}
	}
	var queueReporter interface{ QueueDepth() int }
	if reporter, ok := out.(interface{ QueueDepth() int }); ok {
		queueReporter = reporter
	}
	var statusBar *sink.StatusBar
	statusBarEnabled := sf.statusBar
	if cmd.Flags().Changed("stats-bar") {
		// --stats-bar predates --status-bar; an explicit value still wins.
		statusBarEnabled = sf.statsBar
	}
	if statusBarEnabled && sf.follow && !sf.quiet && isTerminalWriter(stdout) {
		statusBar = sink.NewStatusBar(out, stderr, sink.StatusBarOptions{Enabled: true})
		out = statusBar
	}
	if sf.sinks.metrics != nil {
		if addr := sf.sinks.metrics.Addr(); addr != "" {
			fmt.Fprintf(stderr, "prism: serving metrics on http://%s/metrics\n", addr)
		}
	}
	localOut := out
	if g.rulesFile != "" {
		engine, rulesErr := LoadRulesEngine(g.rulesFile)
		if rulesErr != nil {
			if closer, ok := localOut.(io.Closer); ok {
				_ = closer.Close()
			}
			return rulesErr
		}
		engine.SetStderr(func(format string, args ...any) {
			fmt.Fprintf(stderr, "prism: "+format+"\n", args...)
		})
		out = NewRulesSink(out, engine)
		defer engine.Close()
	}
	g.onAuthReject = func() {
		if sf.sinks.metrics != nil {
			sf.sinks.metrics.RecordAuthRejection()
		}
	}
	g.onAuthClient = func(clientID, transport, outcome string) {
		if sf.sinks.metrics != nil {
			sf.sinks.metrics.RecordAuthClient(clientID, transport, outcome)
		}
	}
	// The output is closed exactly once, whether the run ends normally, is
	// interrupted or fails: the drain closes it, and the deferred teardown
	// closes it when the drain never ran. A second close would report a
	// file that is already closed as an error.
	var closeOutOnce once
	closeOut := func() error {
		if !closeOutOnce.claim() {
			return nil
		}
		closer, ok := localOut.(io.Closer)
		if !ok {
			return nil
		}
		return closer.Close()
	}
	var shutdown func()
	out, shutdown, err = startBroadcasts(ctx, g, out, stderr, cancel)
	if err != nil {
		if closer, ok := localOut.(io.Closer); ok {
			_ = closer.Close()
		}
		return err
	}
	defer shutdown()
	defer func() {
		// A failure to close the output is joined with whatever else
		// went wrong rather than replacing it: two causes are more
		// useful than one, and neither is worth losing.
		err = errors.Join(err, closeOut())
	}()

	// The de-duplicator sits between the tailer and the output shaping, so
	// a re-polled event is suppressed for every sink downstream — including
	// a fanout directory — without any of them knowing about it.
	if sf.dedupWindow > 0 {
		dedupOut = stream.NewDedupSink(out, sf.dedupWindow)
		out = dedupOut
	}

	if len(sf.topicPatterns) > 0 {
		patterns, err := stream.CompileTopicPatterns(sf.topicPatterns)
		if err != nil {
			return err
		}
		out = stream.NewPatternSink(out, patterns)
	}

	// The fanout shares this stream's records: the demux inside writes one
	// NDJSON file per contract while stdout keeps the combined stream.
	var fan *fanoutSink
	if sf.fanoutDir != "" {
		f, err := newFanoutSink(sf.fanoutDir)
		if err != nil {
			return err
		}
		fan = f
		out = &teeSink{main: out, second: fan}
		defer func() {
			// Wind the demux down whatever happened above: it drains, flushes
			// and closes every per-contract file, and joins any sink error
			// with err so a fanout failure still fails the command.
			err = errors.Join(err, fan.finish())
		}()
	}

	// The cursor metadata file is opened before the stream starts, so a
	// recorded cursor is known before the first fetch and the pruner is
	// running for the whole of the run.
	state, err := openCursorState(ctx, sf, sf.stateKey, g.network, stderr)
	if err != nil {
		return err
	}
	var closeStateOnce once
	closeState := func() error {
		if !closeStateOnce.claim() {
			return nil
		}
		// The context may already be cancelled by an interrupt, but the
		// final compaction is local work that should still happen.
		return state.close(context.WithoutCancel(ctx))
	}
	defer func() {
		err = errors.Join(err, closeState())
	}()

	opts, err := sf.options(stderr, sf.quiet)
	if err != nil {
		return err
	}
	if sf.walDir != "" {
		wal, walErr := stream.OpenWALWithOptions(sf.walDir, stream.WALOptions{
			OnWarn: func(msg string) {
				if !sf.quiet {
					fmt.Fprintf(stderr, "prism: %s\n", msg)
				}
			},
		})
		if walErr != nil {
			return fmt.Errorf("opening wal: %w", walErr)
		}
		defer func() {
			err = errors.Join(err, wal.Close())
		}()
		opts.WAL = wal
	}
	if sf.dryRun && opts.Filter != nil {
		opts.Filter = dryRunFilter{next: opts.Filter, diagnostics: stderr}
	}
	opts.Process = sf.process

	// The health server is started before the stream so the probes answer
	// from the first moment, rather than only once the stream is running.
	healthServer, health, err := startHealthServer(ctx, sf, stderr)
	if err != nil {
		return err
	}
	if healthServer != nil {
		defer func() {
			err = errors.Join(err, healthServer.Close())
		}()
	}
	if health != nil {
		if rpcInfo != nil {
			health.SetRPCVersionInfo(*rpcInfo)
		}
		onRetry := opts.OnRetry
		opts.OnRetry = func(attempt int, delay time.Duration, retryErr error) {
			// A failed call is proof that the endpoint did not answer.
			health.SetRPCReachable(false)
			if onRetry != nil {
				onRetry(attempt, delay, retryErr)
			}
		}
		onGap := opts.OnGap
		opts.OnGap = func(event stream.GapEvent) {
			health.SetGapped(true)
			if onGap != nil {
				onGap(event)
			}
		}
		opts.OnProgress = func(progress stream.Progress) {
			health.RecordProgress(progress)
		}
	}

	// The metrics sink and the status bar both live on the poll cycle: a scrape
	// or a footer refresh must show the lag of the newest poll even when that
	// poll emitted nothing.
	metrics := sf.sinks.metrics
	otelMetrics := g.otelMetricsSink
	if metrics != nil {
		metrics.SetBuildInfo(currentBuildInfo())
		if health != nil {
			// One scrape returns sink, health, runtime and process
			// metrics; the health port keeps the probes.
			metrics.SetHealthMonitor(health)
		}
		if urls := rpc.ResolveURLs(g.rpcURLs); len(urls) > 0 {
			metrics.SetRPCEndpoint(RedactURL(urls[0]))
		}
	}
	onProgress := opts.OnProgress
	opts.OnProgress = func(progress stream.Progress) {
		if onProgress != nil {
			onProgress(progress)
		}
		if statusBar != nil {
			statusBar.Update(progress)
		}
		if metrics != nil {
			metrics.SetLedgerLag(int64(progress.Lag()))
			if queueReporter != nil {
				metrics.SetQueueDepth(int64(queueReporter.QueueDepth()))
			}
			if pool, ok := client.(interface{ Status() []rpc.EndpointStatus }); ok {
				if statuses := pool.Status(); len(statuses) > 0 {
					metrics.SetRPCEndpoints(statuses)
				}
			}
		}
		if otelMetrics != nil {
			otelMetrics.SetLedgerLag(int64(progress.Lag()))
			if queueReporter != nil {
				otelMetrics.SetQueueDepth(int64(queueReporter.QueueDepth()))
			}
		}
	}
	onFetchLatency := opts.OnFetchLatency
	if metrics != nil || otelMetrics != nil {
		opts.OnFetchLatency = func(d time.Duration) {
			if onFetchLatency != nil {
				onFetchLatency(d)
			}
			if metrics != nil {
				metrics.ObserveRPCLatency(d)
			}
			if otelMetrics != nil {
				otelMetrics.ObserveRPCLatency(d)
			}
		}
	}
	if otelMetrics != nil {
		onRetry := opts.OnRetry
		opts.OnRetry = func(attempt int, delay time.Duration, retryErr error) {
			otelMetrics.RecordRetry()
			if onRetry != nil {
				onRetry(attempt, delay, retryErr)
			}
		}
		onGap := opts.OnGap
		opts.OnGap = func(event stream.GapEvent) {
			otelMetrics.RecordGap()
			if onGap != nil {
				onGap(event)
			}
		}
	}
	if metrics != nil {
		if rpcInfo != nil {
			metrics.SetRPCInfo(rpcInfo.RPCVersion, rpcInfo.CaptiveCoreVersion, rpcInfo.ProtocolVersion)
		}
		onRateLimitWait := opts.OnRateLimitWait
		opts.OnRateLimitWait = func(d time.Duration) {
			metrics.RecordRateLimitWait(d)
			if onRateLimitWait != nil {
				onRateLimitWait(d)
			}
		}
	}

	// The lease makes this instance the leader or a standby. Only the leader
	// fetches, so two instances sharing a state file never emit the same
	// records twice.
	election, err := leaderElection(ctx, sf, health, stderr)
	if err != nil {
		return err
	}
	if election != nil {
		defer func() {
			// Releasing the lease lets a standby take over at once
			// instead of waiting out the TTL.
			err = errors.Join(err, election.Close())
		}()
		opts.Leader = election
		if state != nil {
			// The cursor the previous leader committed is where this
			// one picks the stream up.
			opts.LeaderResume = func(resumeCtx context.Context) (string, error) {
				meta, found, err := state.store.Latest(resumeCtx, state.key)
				if err != nil {
					return "", err
				}
				if !found {
					return "", nil
				}
				return meta.Cursor, nil
			}
		}
	}

	// --since is an explicit position like --from, so it is resolved here and
	// overrides whatever the caller passed.
	since, err := sf.resolveSince(cmd, client, stderr)
	if err != nil {
		return err
	}
	if since != 0 {
		from = since
	}

	// Durable persistence is opt-in: only a DSN (flag or environment) opens
	// anything, and without one no connection is ever attempted.
	key := streamKey
	dsn := sf.pgDSN
	if dsn == "" {
		dsn = sf.statePG
	}
	if dsn == "" {
		dsn = os.Getenv(envPGDSN)
	}
	store, closeStore, err := openCursorStore(ctx, dsn)
	if err != nil {
		return err
	}
	if closeStore != nil {
		defer func() {
			if closeErr := closeStore(); closeErr != nil {
				fmt.Fprintf(stderr, "prism: closing the PostgreSQL cursor store: %v\n", closeErr)
			}
		}()
	}
	opts.Store = store
	opts.StoreKey = key

	if state != nil {
		// An explicit --from or --since wins over a recorded cursor: the
		// operator asked for a position, so it is the position that counts.
		if from == 0 {
			opts.StartCursor = state.cursor
		}
		opts.OnPage = func(page stream.Page) {
			if recordErr := state.record(ctx, page); recordErr != nil {
				fmt.Fprintf(stderr, "prism: recording cursor metadata: %v\n", recordErr)
			}
		}
	} else if sf.stateFile != "" {
		streamID := sf.resolveStreamID(cmd, g.network)
		file, err := stream.OpenStateFileWithOptions(sf.stateFile, stream.StateFileOptions{
			StreamID:  streamID,
			Retention: sf.state.retention,
		})
		if err != nil {
			return err
		}
		if !sf.quiet && sf.verbosity > 0 {
			fmt.Fprintf(stderr, "prism: state file %s, stream %s\n", file.Path(), streamID)
		}
		// History is pruned during saves, and also on a timer so a stream
		// that goes quiet still has its old checkpoints compacted.
		stopCompaction := file.StartCompaction(ctx, stream.DefaultStateCompactInterval, func(err error) {
			fmt.Fprintf(stderr, "prism: compacting state file history: %v\n", err)
		})
		defer stopCompaction()
		if sf.from != 0 {
			saved, loadErr := file.Load()
			if loadErr != nil {
				return loadErr
			}
			if saved.Source == cmd.Name() && saved.PagingToken != "" {
				fmt.Fprintf(stderr,
					"prism: resuming the %s stream from %s (ledger %d); ignoring --from\n",
					cmd.Name(), file.Path(), saved.Ledger)
			}
		}
		opts.State = file
		if dedupOut != nil && sf.dedupPersist > 0 {
			// The window travels with the checkpoint, so the records a
			// restart replays from just before it are still recognised.
			opts.DedupWindow = dedupOut.Window()
			opts.DedupPersist = min(sf.dedupPersist, sf.dedupWindow)
		}
	}

	startFrom := from
	if startFrom == 0 && opts.StartCursor == "" {
		if opts.State != nil {
			saved, err := opts.State.Load()
			if err == nil && saved.Ledger != 0 && (saved.PagingToken != "" || saved.Source == cmd.Name()) {
				startFrom = saved.Ledger
				if sf.resume && !sf.quiet {
					fmt.Fprintf(stderr, "prism: resuming %s from %s (ledger %d)\n",
						cmd.Name(), sf.stateFile, saved.Ledger)
				}
			}
		}
		if startFrom == 0 {
			if client == nil {
				// Push sources such as Horizon start at cursor=now and do not
				// need an RPC head ledger.
				startFrom = 1
			} else {
				// Starting "now" means asking the server where now is; the
				// RPC requires a concrete start ledger.
				latest, err := latestLedger(ctx, client)
				if err != nil {
					return err
				}
				startFrom = latest
			}
		}
	}

	// While following, the same distance can be asked for again at runtime:
	// SIGUSR2 asks the stream to step back, and the records in between are
	// processed a second time.
	if hasRewind && sf.follow {
		controller := stream.NewRewindController()
		opts.Rewind = controller
		opts.OnRewind = func(target stream.RewindTarget) {
			if dedupOut != nil {
				dedupOut.Reset()
			}
			if !sf.quiet {
				fmt.Fprintf(stderr, "prism: rewound %d ledgers back to ledger %d\n",
					target.Back, target.Ledger)
			}
		}
		watcher := newRewindWatcher(ctx, notifyRewindSignals(), controller, distance, stderr)
		defer watcher.Close()
	}

	if from > 0 && sf.backfillWorkers > 1 {
		drainer, err := stream.NewDrainer(stream.DrainerConfig{
			NewSource:        newSource,
			Sink:             out,
			Filter:           sf.filter,
			From:             from,
			Until:            sf.untilLedger,
			Workers:          sf.backfillWorkers,
			Limit:            sf.limit,
			GapStrategy:      opts.GapStrategy,
			MaxGapRecoveries: opts.MaxGapRecoveries,
			Backoff:          opts.Backoff,
			MaxRetries:       opts.MaxRetries,
			Clock:            opts.Clock,
			OnRetry:          opts.OnRetry,
			OnGap:            opts.OnGap,
			OnPage:           opts.OnPage,
		})
		if err != nil {
			return err
		}

		summary.start()
		stats, err := drainer.Run(ctx)
		summary.add(stats)
		if err != nil {
			return reportStreamError(err, stderr, store, key)
		}
		if sf.limit > 0 {
			remaining := sf.limit - stats.Emitted
			if remaining <= 0 {
				return nil
			}
			opts.Limit = remaining
		}
		// The drain stops at --until-ledger once the network has reached it,
		// which exhausts the range: there is nothing left to follow.
		if sf.untilLedger > 0 && drainer.Until() >= sf.untilLedger {
			return nil
		}
		if !sf.follow {
			stats.LastLedger = drainer.Until()
			return unfinishedRange(sf, stats, stderr)
		}
		if drainer.Until() >= from {
			if drainer.Until() == ^uint32(0) {
				return fmt.Errorf("cannot follow beyond the maximum ledger sequence")
			}
			startFrom = drainer.Until() + 1
		}
	}

	src, err := newSource(startFrom)
	if err != nil {
		return err
	}

	// --heartbeat prints a line on stderr whenever the follow loop waits
	// an interval without delivering a record, so a quiet contract is
	// distinguishable from a hung process. The beat is driven by slicing
	// the tailer's own waits and by marking delivered pages, so it runs
	// on the tailer's goroutine and holds nothing to clean up. The
	// backfill above keeps the plain clock: its waits are fetch retries,
	// not idle follow intervals.
	if beat := newHeartbeat(sf.heartbeat, stderr); beat != nil {
		clock := opts.Clock
		if clock == nil {
			clock = stream.RealClock{}
		}
		opts.Clock = &heartbeatClock{clock: clock, beat: beat}
		onPage := opts.OnPage
		opts.OnPage = func(page stream.Page) {
			beat.mark()
			if onPage != nil {
				onPage(page)
			}
		}
	}

	tailer, err := stream.NewTailer(src, out, opts)
	if err != nil {
		closeSink(out)
		return err
	}
	summary.start()
	runErr := tailer.Run(ctx)

	// The stream has stopped fetching, either because it finished or
	// because it was interrupted. Everything it is still holding is
	// flushed now, within the drain timeout, so the final cursor is
	// committed before the process goes away.
	//
	// The counters are snapshotted before the drain is started: a drain
	// that overruns the timeout is abandoned to its goroutine, which may
	// still be emitting while the summary prints, so afterwards only a
	// drain that completed — joined by runWithTimeout's receive — is read
	// afresh.
	stats := tailer.Stats()
	dropped := dedupDropped(dedupOut)
	// Capture sampling and rate limiting stats from the SampleFilter if present.
	var sampled, rateLimited int
	if filterSrc, ok := src.(*stream.SampleFilter); ok {
		sampled = filterSrc.Sampled()
		rateLimited = filterSrc.RateLimited()
	}
	drainErr := runWithTimeout(sf.drainTimeout, func() error {
		var errs []error
		if err := tailer.Drain(context.WithoutCancel(ctx), sf.drainTimeout); err != nil {
			errs = append(errs, err)
		}
		if err := closeOut(); err != nil {
			errs = append(errs, err)
		}
		if err := closeState(); err != nil {
			errs = append(errs, err)
		}
		return errors.Join(errs...)
	})
	if drainErr != nil {
		fmt.Fprintf(stderr, "prism: draining the stream: %v\n", drainErr)
		if runErr == nil {
			runErr = drainErr
		}
	}
	if errors.Is(drainErr, errTimedOut) {
		// Abandoned mid-drain: report the pre-drain snapshot rather
		// than reading state the abandoned goroutine still owns, and
		// let the deferred report skip the dedup sink for the same
		// reason.
		drainAbandoned = true
		summary.add(stats)
		summary.addDuplicates(dropped)
	} else {
		summary.add(tailer.Stats())
	}
	// Add sampled and rate limited counts to summary
	if sampled > 0 || rateLimited > 0 {
		summary.addSampled(sampled)
		summary.addRateLimited(rateLimited)
	}
	// A cancelled run (Ctrl-C, SIGTERM) stopped where it was asked to, so
	// only a run that ended on its own is checked against its end bound.
	if runErr == nil && ctx.Err() == nil {
		if err := unfinishedRange(sf, stats, stderr); err != nil {
			return err
		}
	}
	return reportStreamError(runErr, stderr, store, key)
}

// unfinishedRange reports, as exit code 2, a bounded run that ended before
// its end bound. Without --follow a stream stops once it has caught up with
// the network, so an --until-ledger or --until-time the network has not
// reached yet leaves the range unfinished. Exit 0 then means "the range is
// exhausted" and exit 2 "it is not yet", which a script can branch on without
// parsing output. A run with no end bound, with --follow (which waits for
// the bound), or one that stopped at --limit is not affected.
func unfinishedRange(sf *streamFlags, stats stream.Stats, stderr io.Writer) error {
	if sf.follow || stats.EndReached || (sf.limit > 0 && stats.Emitted >= sf.limit) {
		return nil
	}
	var bound string
	switch {
	case sf.untilLedger > 0:
		bound = fmt.Sprintf("--until-ledger %d", sf.untilLedger)
	case sf.untilTime != "":
		bound = "--until-time " + sf.untilTime
	default:
		return nil
	}
	msg := "the range is not exhausted: caught up with the network before reaching " + bound
	if stats.LastLedger > 0 {
		msg = fmt.Sprintf("the range is not exhausted: caught up with the network at ledger %d, before reaching %s",
			stats.LastLedger, bound)
	}
	if !sf.quiet {
		fmt.Fprintf(stderr, "prism: %s\n", msg)
		if stats.LastLedger > 0 && stats.LastLedger < ^uint32(0) {
			fmt.Fprintf(stderr, "prism: rerun later with --from %d to continue, or add --follow to wait for the rest\n",
				stats.LastLedger+1)
		}
	}
	return &ExitCodeError{Code: 2, Message: msg}
}

func reportStreamError(err error, stderr io.Writer, store stream.CursorStore, key string) error {
	var gap *stream.GapError
	if errors.As(err, &gap) {
		fmt.Fprintf(stderr, "prism: %v\n", gap)
		fmt.Fprintf(stderr,
			"prism: restart with --from %d to resume from the oldest data the server still has\n",
			gap.Oldest)
		if store != nil {
			fmt.Fprintf(stderr,
				"prism: that starts a fresh stream with a new cursor row; the stale row for %q can be deleted\n",
				key)
		}
		return &ExitCodeError{Code: 2, Message: gap.Error()}
	}
	return err
}

// latestLedger asks the server where the head is, so a stream with no --from
// can start at "now".
func latestLedger(ctx context.Context, client rpc.Client) (uint32, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := client.GetLatestLedger(ctx)
	if err != nil {
		return 0, fmt.Errorf("determining the latest ledger: %w", err)
	}
	if resp.Sequence == 0 {
		return 0, fmt.Errorf("server did not report a latest ledger; pass --from to choose a start point")
	}
	return resp.Sequence, nil
}

// resolveWatchlistFlag folds --contracts-file, the original spelling, into
// --watchlist. Naming the same file twice is harmless; naming two different
// files is ambiguous and rejected rather than silently picking one.
func resolveWatchlistFlag(watchlist, contractsFile string) (string, error) {
	switch {
	case watchlist == "":
		return contractsFile, nil
	case contractsFile == "" || contractsFile == watchlist:
		return watchlist, nil
	default:
		return "", fmt.Errorf("--watchlist and --contracts-file name different files; use only --watchlist")
	}
}

// watchlistLogLimit caps how many addresses one reload line spells out, so
// replacing a several-hundred-contract file does not flood stderr.
const watchlistLogLimit = 10

// logWatchlistChange reports a hot reload on stderr. The stream itself keeps
// running; this line is the operator's confirmation that the edit landed.
func logWatchlistChange(w io.Writer, path string, change stream.WatchlistChange) {
	fmt.Fprintf(w, "prism: watchlist %s reloaded: +%d added, -%d removed, now watching %d contracts\n",
		path, len(change.Added), len(change.Removed), change.Total)
	logIDs := func(sign string, ids []string) {
		for i, id := range ids {
			if i == watchlistLogLimit {
				fmt.Fprintf(w, "prism:   %s ... and %d more\n", sign, len(ids)-watchlistLogLimit)
				return
			}
			fmt.Fprintf(w, "prism:   %s %s\n", sign, id)
		}
	}
	logIDs("+", change.Added)
	logIDs("-", change.Removed)
	if change.Total == 0 {
		fmt.Fprintln(w, "prism: watchlist is empty; the stream stays open and resumes when contracts are added")
	}
}
