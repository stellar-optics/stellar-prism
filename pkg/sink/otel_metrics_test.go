package sink_test

import (
	"context"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

// TestOTelMetricsPublishesInstrumentsAfterShortStream drives a short tailer
// run through the same hooks the CLI wires and collects from an in-memory
// OTel reader to verify every expected instrument is present.
func TestOTelMetricsPublishesInstrumentsAfterShortStream(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
		sdkmetric.WithResource(mustResource(t)),
	)
	t.Cleanup(func() {
		if err := meterProvider.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	})

	now := time.Unix(1_700_000_010, 0).UTC()
	metrics, err := sink.NewOTelMetrics(sink.OTelMetricsOptions{
		Meter: meterProvider.Meter("test"),
		Now:   func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewOTelMetrics() error = %v", err)
	}

	records := []stream.Record{
		{
			ID:       "00000000000000000001",
			Sequence: 42,
			Time:     now.Add(-2 * time.Second),
			Kind:     stream.KindEvent,
			Event:    &stream.Event{Type: "contract", ContractID: "CABC"},
		},
		{
			ID:       "00000000000000000002",
			Sequence: 43,
			Time:     now.Add(-time.Second),
			Kind:     stream.KindEvent,
			Event:    &stream.Event{Type: "system", ContractID: "CABC"},
		},
	}
	src := streamtest.NewFakeSource(stream.Batch{
		Records:    records,
		Latest:     45,
		NextCursor: "2",
		Oldest:     1,
	})
	opts := stream.Options{
		Limit: 2,
		OnProgress: func(progress stream.Progress) {
			metrics.SetLedgerLag(int64(progress.Lag()))
			metrics.SetQueueDepth(3)
		},
		OnFetchLatency: metrics.ObserveRPCLatency,
		OnRetry: func(int, time.Duration, error) {
			metrics.RecordRetry()
		},
		OnGap: func(stream.GapEvent) {
			metrics.RecordGap()
		},
	}
	tailer, tErr := stream.NewTailer(src, metrics, opts)
	if tErr != nil {
		t.Fatal(tErr)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	metrics.RecordRetry()
	metrics.RecordGap()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect() error = %v", err)
	}
	names := metricNames(rm)
	for _, want := range []string{
		sink.OTelMetricRecords,
		sink.OTelMetricEvents,
		sink.OTelMetricErrors,
		sink.OTelMetricGaps,
		sink.OTelMetricRetries,
		sink.OTelMetricEventsProcessed,
		sink.OTelMetricLedgerLatency,
		sink.OTelMetricRPCLatency,
		sink.OTelMetricLedgerSequence,
		sink.OTelMetricLedgerLag,
		sink.OTelMetricQueueDepth,
	} {
		if _, ok := names[want]; !ok {
			t.Errorf("collected metrics missing %q; got %v", want, names)
		}
	}
}

func mustResource(t *testing.T) *resource.Resource {
	t.Helper()
	res, err := stream.NewTelemetryResource("v0.1.0", "testnet")
	if err != nil {
		t.Fatalf("NewTelemetryResource() error = %v", err)
	}
	return res
}

func metricNames(rm metricdata.ResourceMetrics) map[string]metricdata.Metrics {
	out := make(map[string]metricdata.Metrics)
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			out[metric.Name] = metric
		}
	}
	return out
}
