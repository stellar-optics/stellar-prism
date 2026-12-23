package sink_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/parquet-go/parquet-go"
	lensformat "github.com/stellar-optics/stellar-xdr-lens/pkg/lens/format"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

// TestSinkConformance runs the shared stream.Sink contract suite against
// every in-tree sink. Each destination is a fake or a local httptest server,
// so the suite stays offline like the rest of `go test ./...`.
//
// PagerDutySink and TelegramSink are alert dispatchers rather than
// stream.Sinks (they have no Flush), so they are not listed.
func TestSinkConformance(t *testing.T) {
	t.Parallel()

	factories := map[string]streamtest.SinkFactory{
		"AMQP":                amqpHarness,
		"AsyncFanout":         asyncFanoutHarness,
		"Audit":               auditHarness,
		"AwsSns":              snsHarness,
		"AwsSqs":              sqsHarness,
		"ClickHouse":          clickHouseHarness,
		"CloudStorage":        cloudStorageHarness,
		"CSV":                 csvHarness,
		"DLQ":                 dlqHarness,
		"DryRun":              dryRunHarness,
		"Elasticsearch":       elasticsearchHarness,
		"Exec":                execHarness,
		"Fanout":              fanoutHarness,
		"FileRotator":         fileRotatorHarness,
		"GRPC":                grpcHarness,
		"Human":               humanHarness,
		"Kafka":               kafkaHarness,
		"MultiSink":           multiSinkHarness,
		"NATS":                natsHarness,
		"NDJSON":              ndjsonHarness,
		"OTelMetrics":         otelMetricsHarness,
		"Parquet":             parquetHarness,
		"ParquetSink":         parquetSinkHarness,
		"Prometheus":          prometheusHarness,
		"PubSub":              pubSubHarness,
		"RollingFile":         rollingFileHarness,
		"SSE":                 sseHarness,
		"StatusBar":           statusBarHarness,
		"Syslog":              syslogHarness,
		"Timescale":           timescaleHarness,
		"Webhook":             webhookHarness,
		"WebhookBatch":        webhookBatchHarness,
		"WebSocket":           webSocketHarness,
		"ZeroMQ":              zeroMQHarness,
		"stream.Batcher":      batcherHarness,
		"stream.DedupSink":    dedupHarness,
		"stream.PatternSink":  patternHarness,
		"stream.SinkFunc":     sinkFuncHarness,
		"streamtest.Recorder": recordingHarness,
	}
	for name, factory := range factories {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			streamtest.RunSinkConformance(t, factory)
		})
	}
}

// lockedBuffer is a bytes.Buffer safe for a sink's background goroutines.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) lines() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Count(b.buf.Bytes(), []byte{'\n'})
}

// counter counts deliveries reported by a fake destination.
type counter struct {
	mu sync.Mutex
	n  int
}

func (c *counter) add(n int) {
	c.mu.Lock()
	c.n += n
	c.mu.Unlock()
}

func (c *counter) get() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// countLines counts the newline-terminated lines in every file matching
// pattern.
func countLines(t testing.TB, pattern string) int {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatalf("glob %s: %v", pattern, err)
	}
	total := 0
	for _, path := range matches {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		total += bytes.Count(data, []byte{'\n'})
	}
	return total
}

func ndjsonHarness(testing.TB) streamtest.SinkHarness {
	var out lockedBuffer
	return streamtest.SinkHarness{Sink: sink.NewNDJSON(&out, true), Delivered: out.lines}
}

func csvHarness(t testing.TB) streamtest.SinkHarness {
	var out lockedBuffer
	s, err := sink.NewCSVSink(&out, sink.CSVOptions{})
	if err != nil {
		t.Fatalf("NewCSVSink() error = %v", err)
	}
	// The header row is written with the first record.
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return max(out.lines()-1, 0) }}
}

func humanHarness(testing.TB) streamtest.SinkHarness {
	// The human rendering spans several lines per record and has no
	// per-record marker worth parsing, so only the contract is checked.
	var out lockedBuffer
	return streamtest.SinkHarness{Sink: sink.NewHuman(&out, lensformat.Palette{}, true)}
}

func dryRunHarness(testing.TB) streamtest.SinkHarness {
	return streamtest.SinkHarness{Sink: sink.NewDryRunSink(io.Discard)}
}

func recordingHarness(testing.TB) streamtest.SinkHarness {
	rec := streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:           rec,
		Delivered:      func() int { return len(rec.Records()) },
		ConcurrentEmit: true,
	}
}

func sinkFuncHarness(testing.TB) streamtest.SinkHarness {
	var n counter
	return streamtest.SinkHarness{
		Sink:           stream.SinkFunc(func(stream.Record) error { n.add(1); return nil }),
		Delivered:      n.get,
		ConcurrentEmit: true,
	}
}

func dlqHarness(t testing.TB) streamtest.SinkHarness {
	primary := streamtest.NewRecordingSink()
	s, err := sink.NewDLQ(primary, io.Discard, sink.DLQOptions{})
	if err != nil {
		t.Fatalf("NewDLQ() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return len(primary.Records()) }}
}

func fanoutHarness(testing.TB) streamtest.SinkHarness {
	first, second := streamtest.NewRecordingSink(), streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:      sink.NewFanout(first, second),
		Delivered: func() int { return min(len(first.Records()), len(second.Records())) },
	}
}

func asyncFanoutHarness(testing.TB) streamtest.SinkHarness {
	first, second := streamtest.NewRecordingSink(), streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:           sink.NewAsyncFanout([]stream.Sink{first, second}, sink.AsyncFanoutOptions{Buffer: 8}),
		Delivered:      func() int { return min(len(first.Records()), len(second.Records())) },
		ConcurrentEmit: true,
	}
}

func multiSinkHarness(t testing.TB) streamtest.SinkHarness {
	first, second := streamtest.NewRecordingSink(), streamtest.NewRecordingSink()
	s, err := sink.NewMultiSink([]stream.Sink{first, second}, sink.MultiSinkOptions{})
	if err != nil {
		t.Fatalf("NewMultiSink() error = %v", err)
	}
	return streamtest.SinkHarness{
		Sink:           s,
		Delivered:      func() int { return min(len(first.Records()), len(second.Records())) },
		ConcurrentEmit: true,
	}
}

func statusBarHarness(testing.TB) streamtest.SinkHarness {
	next := streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:      sink.NewStatusBar(next, io.Discard, sink.StatusBarOptions{Enabled: true}),
		Delivered: func() int { return len(next.Records()) },
	}
}

func batcherHarness(testing.TB) streamtest.SinkHarness {
	next := streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		// Three per batch, so four records leave one buffered for Flush.
		Sink:           stream.NewBatcher(next, stream.BatcherOptions{MaxRecords: 3, MaxDelay: time.Hour}),
		Delivered:      func() int { return len(next.Records()) },
		ConcurrentEmit: true,
	}
}

func dedupHarness(testing.TB) streamtest.SinkHarness {
	next := streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:      stream.NewDedupSink(next, 64),
		Delivered: func() int { return len(next.Records()) },
	}
}

func patternHarness(t testing.TB) streamtest.SinkHarness {
	patterns, err := stream.CompileTopicPatterns([]string{"*"})
	if err != nil {
		t.Fatalf("CompileTopicPatterns() error = %v", err)
	}
	next := streamtest.NewRecordingSink()
	return streamtest.SinkHarness{
		Sink:      stream.NewPatternSink(next, patterns),
		Delivered: func() int { return len(next.Records()) },
	}
}

func auditHarness(t testing.TB) streamtest.SinkHarness {
	path := filepath.Join(t.TempDir(), "audit.log")
	s, err := sink.NewAuditSink(sink.AuditOptions{Path: path, CheckpointRecords: 1000})
	if err != nil {
		t.Fatalf("NewAuditSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return countAuditEntries(t, path) }}
}

// countAuditEntries counts the record entries of an audit trail, leaving
// out the signed checkpoints written between them.
func countAuditEntries(t testing.TB, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("reading audit trail: %v", err)
	}
	n := 0
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, `"recordId"`) {
			n++
		}
	}
	return n
}

func fileRotatorHarness(t testing.TB) streamtest.SinkHarness {
	dir := t.TempDir()
	s, err := sink.NewFileRotator(filepath.Join(dir, "records.ndjson"), func(w io.Writer) stream.Sink {
		return sink.NewNDJSON(w, false)
	}, sink.RotatorOptions{})
	if err != nil {
		t.Fatalf("NewFileRotator() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return countLines(t, filepath.Join(dir, "records.ndjson*")) }}
}

func rollingFileHarness(t testing.TB) streamtest.SinkHarness {
	dir := t.TempDir()
	s, err := sink.NewRollingFileSink(filepath.Join(dir, "records.ndjson"), func(w io.Writer) stream.Sink {
		return sink.NewNDJSON(w, false)
	}, sink.RollingFileSinkOptions{MaxSizeMB: 1})
	if err != nil {
		t.Fatalf("NewRollingFileSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return countLines(t, filepath.Join(dir, "records.ndjson*")) }}
}

// fakeAMQPPub records published AMQP messages.
type fakeAMQPPub struct{ counter }

func (p *fakeAMQPPub) Publish(context.Context, sink.AMQPMessage) error { p.add(1); return nil }
func (*fakeAMQPPub) Close() error                                      { return nil }

func amqpHarness(t testing.TB) streamtest.SinkHarness {
	pub := &fakeAMQPPub{}
	s, err := sink.NewAMQP(sink.AMQPConfig{Queue: "q", Exchange: "x"}, pub)
	if err != nil {
		t.Fatalf("NewAMQP() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: pub.get}
}

// fakeKafkaWriter records produced Kafka messages.
type fakeKafkaWriter struct{ counter }

func (p *fakeKafkaWriter) WriteMessages(_ context.Context, msgs ...sink.KafkaMessage) error {
	p.add(len(msgs))
	return nil
}
func (*fakeKafkaWriter) Close() error { return nil }

func kafkaHarness(t testing.TB) streamtest.SinkHarness {
	producer := &fakeKafkaWriter{}
	s, err := sink.NewKafka(sink.KafkaConfig{Topic: "stellar"}, producer)
	if err != nil {
		t.Fatalf("NewKafka() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: producer.get}
}

// fakeSQSClient acknowledges every message of a batch.
type fakeSQSClient struct{ counter }

func (c *fakeSQSClient) SendMessageBatch(_ context.Context, in *sqs.SendMessageBatchInput, _ ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error) {
	c.add(len(in.Entries))
	out := &sqs.SendMessageBatchOutput{}
	for _, e := range in.Entries {
		out.Successful = append(out.Successful, sqstypes.SendMessageBatchResultEntry{Id: e.Id})
	}
	return out, nil
}

func sqsHarness(t testing.TB) streamtest.SinkHarness {
	client := &fakeSQSClient{}
	s, err := sink.NewAwsSqsSink(client, "https://sqs.local/queue", false, false)
	if err != nil {
		t.Fatalf("NewAwsSqsSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: client.get}
}

// fakeSNSClient acknowledges every published message.
type fakeSNSClient struct{ counter }

func (c *fakeSNSClient) Publish(context.Context, *sns.PublishInput, ...func(*sns.Options)) (*sns.PublishOutput, error) {
	c.add(1)
	return &sns.PublishOutput{}, nil
}

func (c *fakeSNSClient) PublishBatch(_ context.Context, in *sns.PublishBatchInput, _ ...func(*sns.Options)) (*sns.PublishBatchOutput, error) {
	c.add(len(in.PublishBatchRequestEntries))
	out := &sns.PublishBatchOutput{}
	for _, e := range in.PublishBatchRequestEntries {
		out.Successful = append(out.Successful, snstypes.PublishBatchResultEntry{Id: e.Id})
	}
	return out, nil
}

func snsHarness(t testing.TB) streamtest.SinkHarness {
	client := &fakeSNSClient{}
	s, err := sink.NewAwsSnsSink(client, "arn:aws:sns:us-east-1:000000000000:stellar", false, false)
	if err != nil {
		t.Fatalf("NewAwsSnsSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: client.get}
}

// fakeClickHouseClient records inserted rows.
type fakeClickHouseClient struct{ counter }

func (*fakeClickHouseClient) Exec(context.Context, string) error { return nil }
func (c *fakeClickHouseClient) Insert(_ context.Context, _ string, _ []string, rows [][]any) error {
	c.add(len(rows))
	return nil
}
func (*fakeClickHouseClient) Close() error { return nil }

func clickHouseHarness(t testing.TB) streamtest.SinkHarness {
	client := &fakeClickHouseClient{}
	s, err := sink.NewClickHouseWithClient(context.Background(), client, sink.ClickHouseConfig{Addr: "clickhouse.invalid:9000", BatchSize: 3, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: client.get}
}

// fakeTimescaleDB records copied rows.
type fakeTimescaleDB struct{ counter }

func (*fakeTimescaleDB) Exec(context.Context, string) error { return nil }
func (d *fakeTimescaleDB) CopyRows(_ context.Context, _ string, _ []string, rows [][]any) (int64, error) {
	d.add(len(rows))
	return int64(len(rows)), nil
}

func timescaleHarness(t testing.TB) streamtest.SinkHarness {
	db := &fakeTimescaleDB{}
	s, err := sink.NewTimescaleWithDatabase(context.Background(), db, sink.TimescaleConfig{BatchSize: 3, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("NewTimescaleWithDatabase() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: db.get}
}

// memoryObjectStore keeps uploaded objects and counts the NDJSON lines in
// them.
type memoryObjectStore struct {
	mu    sync.Mutex
	lines int
}

func (s *memoryObjectStore) PutObject(_ context.Context, _ string, body []byte, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines += bytes.Count(body, []byte{'\n'})
	return nil
}

func (s *memoryObjectStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lines
}

func cloudStorageHarness(t testing.TB) streamtest.SinkHarness {
	store := &memoryObjectStore{}
	s, err := sink.NewCloudStorage(sink.CloudStorageOptions{Store: store, Prefix: "prism", BatchRecords: 3})
	if err != nil {
		t.Fatalf("NewCloudStorage() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: store.count}
}

// fakePubSubPublisher acknowledges every message.
type fakePubSubPublisher struct{ counter }

type pubSubResult struct{}

func (pubSubResult) Get(context.Context) (string, error) { return "id", nil }

func (p *fakePubSubPublisher) Publish(context.Context, *pubsub.Message) sink.PublishResult {
	p.add(1)
	return pubSubResult{}
}

func pubSubHarness(t testing.TB) streamtest.SinkHarness {
	pub := &fakePubSubPublisher{}
	s, err := sink.NewPubSubSink(pub, false)
	if err != nil {
		t.Fatalf("NewPubSubSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: pub.get}
}

// fakeNATSPublisher records published messages.
type fakeNATSPublisher struct{ counter }

func (p *fakeNATSPublisher) Publish(string, []byte) error { p.add(1); return nil }

func natsHarness(t testing.TB) streamtest.SinkHarness {
	pub := &fakeNATSPublisher{}
	s, err := sink.NewNATSSink(sink.NATSOptions{Subject: "stellar.events", Publisher: pub})
	if err != nil {
		t.Fatalf("NewNATSSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: pub.get}
}

// fakeZMQPublisher records published frames.
type fakeZMQPublisher struct{ counter }

func (p *fakeZMQPublisher) Publish(string, []byte) error { p.add(1); return nil }
func (*fakeZMQPublisher) Close() error                   { return nil }

func zeroMQHarness(t testing.TB) streamtest.SinkHarness {
	pub := &fakeZMQPublisher{}
	s, err := sink.NewZeroMQSink(sink.ZeroMQOptions{Topic: "{{.ContractID}}", Publisher: pub})
	if err != nil {
		t.Fatalf("NewZeroMQSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: pub.get}
}

// countingWriter counts writes, one per syslog message.
type countingWriter struct{ counter }

func (w *countingWriter) Write(p []byte) (int, error) { w.add(1); return len(p), nil }

func syslogHarness(t testing.TB) streamtest.SinkHarness {
	w := &countingWriter{}
	s, err := sink.NewSyslog(sink.SyslogOptions{Writer: w})
	if err != nil {
		t.Fatalf("NewSyslog() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: w.get}
}

// recordServer is an httptest endpoint that counts the records posted to
// it, using count to read each request body.
func recordServer(t testing.TB, count func(body []byte) int, reply string) (*httptest.Server, *counter) {
	t.Helper()
	var n counter
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n.add(count(body))
		if reply != "" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(reply))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

func jsonArrayLen(field string) func([]byte) int {
	return func(body []byte) int {
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(body, &envelope); err != nil {
			return 0
		}
		var items []json.RawMessage
		if err := json.Unmarshal(envelope[field], &items); err != nil {
			return 0
		}
		return len(items)
	}
}

func webhookHarness(t testing.TB) streamtest.SinkHarness {
	srv, n := recordServer(t, jsonArrayLen("records"), "")
	s, err := sink.NewWebhook(sink.WebhookOptions{URL: srv.URL, BatchSize: 3, MaxDelay: time.Hour})
	if err != nil {
		t.Fatalf("NewWebhook() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: n.get}
}

func webhookBatchHarness(t testing.TB) streamtest.SinkHarness {
	srv, n := recordServer(t, jsonArrayLen("events"), "")
	s, err := sink.NewWebhookBatch(sink.WebhookBatchOptions{URL: srv.URL, BatchSize: 3, BatchTimeout: time.Hour})
	if err != nil {
		t.Fatalf("NewWebhookBatch() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: n.get}
}

func elasticsearchHarness(t testing.TB) streamtest.SinkHarness {
	// A bulk body is an action line followed by a document line per
	// record.
	srv, n := recordServer(t, func(body []byte) int {
		return bytes.Count(body, []byte{'\n'}) / 2
	}, `{"errors":false,"items":[]}`)
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: srv.URL, Index: "stellar", BatchSize: 3, MaxDelay: time.Hour})
	if err != nil {
		t.Fatalf("NewElasticsearchSink() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: n.get}
}

// countParquetRows reads back every finished part file under dir.
func countParquetRows(t testing.TB, dir string) int {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	total := 0
	for _, path := range matches {
		rows, err := parquet.ReadFile[rawParquetRow](path)
		if err != nil {
			t.Fatalf("reading part %s: %v", path, err)
		}
		total += len(rows)
	}
	return total
}

func parquetHarness(t testing.TB) streamtest.SinkHarness {
	dir := t.TempDir()
	s, err := sink.NewParquet(context.Background(), sink.ParquetConfig{Dir: dir, BatchSize: 3, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("NewParquet() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, Delivered: func() int { return countParquetRows(t, dir) }}
}

func parquetSinkHarness(t testing.TB) streamtest.SinkHarness {
	dir := t.TempDir()
	s, err := sink.NewParquetSink(dir)
	if err != nil {
		t.Fatalf("NewParquetSink() error = %v", err)
	}
	// ParquetSink partitions its output into subdirectories, so only the
	// contract is checked here; its layout has dedicated tests.
	return streamtest.SinkHarness{Sink: s}
}

func prometheusHarness(t testing.TB) streamtest.SinkHarness {
	s, err := sink.NewPrometheus(sink.PrometheusOptions{})
	if err != nil {
		t.Fatalf("NewPrometheus() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, ConcurrentEmit: true}
}

func otelMetricsHarness(t testing.TB) streamtest.SinkHarness {
	s, err := sink.NewOTelMetrics(sink.OTelMetricsOptions{})
	if err != nil {
		t.Fatalf("NewOTelMetrics() error = %v", err)
	}
	return streamtest.SinkHarness{Sink: s, ConcurrentEmit: true}
}

func grpcHarness(testing.TB) streamtest.SinkHarness {
	// A broadcast server with no subscribers has no observable
	// destination; its fan-out has dedicated tests.
	return streamtest.SinkHarness{Sink: sink.NewGRPCSink(), ConcurrentEmit: true}
}

func sseHarness(testing.TB) streamtest.SinkHarness {
	return streamtest.SinkHarness{Sink: sink.NewSseServerSink(), ConcurrentEmit: true}
}

func webSocketHarness(testing.TB) streamtest.SinkHarness {
	return streamtest.SinkHarness{Sink: sink.NewWebSocketServerSink(), ConcurrentEmit: true}
}
