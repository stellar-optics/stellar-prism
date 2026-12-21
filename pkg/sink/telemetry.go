package sink

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// OpenTelemetry instrument names. They follow the same names as the
// Prometheus families, using dots instead of underscores and OTel units.
const (
	OTelMetricRecords         = "prism.records"
	OTelMetricEvents          = "prism.events"
	OTelMetricErrors          = "prism.errors"
	OTelMetricGaps            = "prism.gaps"
	OTelMetricRetries         = "prism.retries"
	OTelMetricEventsProcessed = "prism.events.processed"
	OTelMetricLedgerLatency   = "prism.ledger.latency"
	OTelMetricRPCLatency      = "prism.rpc.latency"
	OTelMetricLedgerSequence  = "prism.ledger.sequence"
	OTelMetricLedgerLag       = "prism.ledger.lag"
	OTelMetricQueueDepth      = "prism.queue.depth"
)

// OTelMetricsOptions configures an OTelMetrics adapter.
type OTelMetricsOptions struct {
	// Meter is the meter to create instruments with. Empty uses the
	// process-wide meter provider's prism scope.
	Meter metric.Meter
	// Now is the clock used for ledger latency. Nil means time.Now.
	Now func() time.Time
}

// OTelMetrics implements stream.Sink and publishes the same operational
// instruments as the Prometheus sink over OpenTelemetry. It is a push-side
// adapter: the CLI wires the tailer hooks into its setters and wraps the
// output sink so every emitted record is counted.
type OTelMetrics struct {
	now func() time.Time

	records        metric.Int64Counter
	events         metric.Int64Counter
	errors         metric.Int64Counter
	gaps           metric.Int64Counter
	retries        metric.Int64Counter
	processed      metric.Int64Counter
	ledgerLatency  metric.Float64Histogram
	rpcLatency     metric.Float64Histogram
	ledgerSequence metric.Int64Gauge
	ledgerLag      metric.Int64Gauge
	queueDepth     metric.Int64Gauge
	mu             sync.Mutex
	lastLedgerSeq  int64
}

var _ stream.Sink = (*OTelMetrics)(nil)

// NewOTelMetrics creates the OpenTelemetry instruments and returns the
// adapter. It is a no-op recorder until a meter provider is installed.
func NewOTelMetrics(opts OTelMetricsOptions) (*OTelMetrics, error) {
	meter := opts.Meter
	if meter == nil {
		meter = otel.GetMeterProvider().Meter(stream.TracerName)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	counter := func(name, unit, desc string) (metric.Int64Counter, error) {
		return meter.Int64Counter(name,
			metric.WithUnit(unit),
			metric.WithDescription(desc),
		)
	}
	histogram := func(name, unit, desc string) (metric.Float64Histogram, error) {
		return meter.Float64Histogram(name,
			metric.WithUnit(unit),
			metric.WithDescription(desc),
		)
	}
	gauge := func(name, unit, desc string) (metric.Int64Gauge, error) {
		return meter.Int64Gauge(name,
			metric.WithUnit(unit),
			metric.WithDescription(desc),
		)
	}

	m := &OTelMetrics{now: now}
	var err error
	if m.records, err = counter(OTelMetricRecords, "{record}", "Records emitted by prism."); err != nil {
		return nil, err
	}
	if m.events, err = counter(OTelMetricEvents, "{event}", "Soroban events emitted, by event type."); err != nil {
		return nil, err
	}
	if m.errors, err = counter(OTelMetricErrors, "{error}", "Errors observed while streaming, by stage."); err != nil {
		return nil, err
	}
	if m.gaps, err = counter(OTelMetricGaps, "{gap}", "Retention gaps detected while streaming."); err != nil {
		return nil, err
	}
	if m.retries, err = counter(OTelMetricRetries, "{retry}", "RPC fetch retries attempted."); err != nil {
		return nil, err
	}
	if m.processed, err = counter(OTelMetricEventsProcessed, "{record}", "Records processed by the pipeline."); err != nil {
		return nil, err
	}
	if m.ledgerLatency, err = histogram(OTelMetricLedgerLatency, "s", "Delay between a ledger closing and prism emitting it."); err != nil {
		return nil, err
	}
	if m.rpcLatency, err = histogram(OTelMetricRPCLatency, "s", "Duration of upstream RPC calls."); err != nil {
		return nil, err
	}
	if m.ledgerSequence, err = gauge(OTelMetricLedgerSequence, "{ledger}", "Highest ledger sequence emitted."); err != nil {
		return nil, err
	}
	if m.ledgerLag, err = gauge(OTelMetricLedgerLag, "{ledger}", "Ledgers between the stream position and the chain head."); err != nil {
		return nil, err
	}
	if m.queueDepth, err = gauge(OTelMetricQueueDepth, "{record}", "Records buffered but not yet delivered."); err != nil {
		return nil, err
	}
	return m, nil
}

// Emit implements stream.Sink.
func (m *OTelMetrics) Emit(r stream.Record) error {
	m.observeRecord(context.Background(), r)
	m.processed.Add(context.Background(), 1)
	return nil
}

// EmitBatch implements stream.BatchSink, observing every record in the batch.
func (m *OTelMetrics) EmitBatch(records []stream.Record) error {
	ctx := context.Background()
	for _, r := range records {
		m.observeRecord(ctx, r)
	}
	m.processed.Add(ctx, int64(len(records)))
	return nil
}

func (m *OTelMetrics) observeRecord(ctx context.Context, r stream.Record) {
	m.records.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", string(r.Kind))))
	if r.Event != nil {
		eventType := r.Event.Type
		if eventType == "" {
			eventType = "unknown"
		}
		m.events.Add(ctx, 1, metric.WithAttributes(attribute.String("type", eventType)))
	}
	if int64(r.Sequence) > 0 {
		m.mu.Lock()
		if int64(r.Sequence) > m.lastLedgerSeq {
			m.lastLedgerSeq = int64(r.Sequence)
			m.ledgerSequence.Record(ctx, m.lastLedgerSeq)
		}
		m.mu.Unlock()
	}
	if !r.Time.IsZero() {
		seconds := m.now().Sub(r.Time).Seconds()
		if seconds < 0 {
			seconds = 0
		}
		m.ledgerLatency.Record(ctx, seconds)
	}
}

// Flush implements stream.Sink. Metrics are exported by the provider's
// reader, so there is nothing to flush here.
func (m *OTelMetrics) Flush() error { return nil }

// SetLedgerLag records how many ledgers the stream is behind the chain head.
func (m *OTelMetrics) SetLedgerLag(ledgers int64) {
	if ledgers < 0 {
		ledgers = 0
	}
	m.ledgerLag.Record(context.Background(), ledgers)
}

// SetQueueDepth records how many records are buffered but not yet delivered.
func (m *OTelMetrics) SetQueueDepth(depth int64) {
	if depth < 0 {
		depth = 0
	}
	m.queueDepth.Record(context.Background(), depth)
}

// ObserveRPCLatency records the duration of one upstream RPC call.
func (m *OTelMetrics) ObserveRPCLatency(d time.Duration) {
	seconds := d.Seconds()
	if seconds < 0 {
		seconds = 0
	}
	m.rpcLatency.Record(context.Background(), seconds)
}

// RecordError counts an error by stage ("rpc", "sink", "gap", ...).
func (m *OTelMetrics) RecordError(stage string) {
	if stage == "" {
		stage = "unknown"
	}
	m.errors.Add(context.Background(), 1, metric.WithAttributes(attribute.String("stage", stage)))
}

// RecordGap counts a detected retention gap and its "gap" error stage.
func (m *OTelMetrics) RecordGap() {
	m.gaps.Add(context.Background(), 1)
	m.RecordError("gap")
}

// RecordRetry counts one fetch retry and its "rpc" error stage.
func (m *OTelMetrics) RecordRetry() {
	m.retries.Add(context.Background(), 1)
	m.RecordError("rpc")
}

// startSinkWrite starts a sink_write span for one dispatch to one destination.
//
// The span carries the record's identifying attributes plus the destination's
// position in the fanout and its concrete type, which is what tells a slow
// destination apart from the stream itself in a trace.
func startSinkWrite(ctx context.Context, r stream.Record, index int, destination stream.Sink) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, span := stream.Tracer().Start(ctx, "sink_write")
	// Building the attribute slice and reflecting on the destination type are
	// wasted work when nothing is recording, which is the default.
	if span.IsRecording() {
		span.SetAttributes(stream.RecordAttributes(r)...)
		span.SetAttributes(
			attribute.Int("sink.index", index),
			attribute.String("sink.type", fmt.Sprintf("%T", destination)),
		)
	}
	return ctx, span
}

// startSinkBatchWrite starts the single span that covers a whole batch
// dispatched to one destination. A batch has no single record identity, so the
// span takes the first record's attributes and records how large the batch
// was.
func startSinkBatchWrite(ctx context.Context, records []stream.Record, index int, destination stream.Sink) (context.Context, trace.Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, span := stream.Tracer().Start(ctx, "sink_write")
	if span.IsRecording() {
		span.SetAttributes(attribute.Int("sink.batch_size", len(records)))
		if len(records) > 0 {
			span.SetAttributes(stream.RecordAttributes(records[0])...)
		}
		span.SetAttributes(
			attribute.Int("sink.index", index),
			attribute.String("sink.type", fmt.Sprintf("%T", destination)),
		)
	}
	return ctx, span
}
