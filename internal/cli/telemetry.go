package cli

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// telemetryShutdownTimeout bounds how long the final span flush may take. A
// collector that is unreachable must not hold a finished command open, so the
// batch processor is given a short grace period and then abandoned.
const telemetryShutdownTimeout = 5 * time.Second

// startTelemetry installs the trace and metric providers the whole command
// runs under.
//
// It is called from the root's PersistentPreRunE, after the profiler, so a
// configuration mistake (an unsupported endpoint scheme, a sample rate outside
// 0 to 1) fails before any RPC call is made.
func (g *globalFlags) startTelemetry(ctx context.Context) error {
	shutdown, err := stream.InitTelemetryWithOptions(ctx, stream.TelemetryOptions{
		Endpoint:   g.otelEndpoint,
		SampleRate: g.otelSampleRate,
		Metrics:    g.otelMetrics,
		Version:    Version,
		Network:    g.network,
	})
	if err != nil {
		return err
	}
	if strings.TrimSpace(g.otelEndpoint) != "" && g.otelMetrics {
		metrics, metricsErr := sink.NewOTelMetrics(sink.OTelMetricsOptions{})
		if metricsErr != nil {
			_ = shutdown(ctx)
			return metricsErr
		}
		g.otelMetricsSink = metrics
	}
	g.telemetryShutdown = shutdown
	return nil
}

// stopTelemetry flushes buffered spans and metrics and shuts the providers
// down. It is a no-op when telemetry was never enabled, which is the default.
func (g *globalFlags) stopTelemetry() error {
	g.otelMetricsSink = nil
	if g.telemetryShutdown == nil {
		return nil
	}
	shutdown := g.telemetryShutdown
	g.telemetryShutdown = nil

	ctx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)
	defer cancel()
	return shutdown(ctx)
}

// otelMetricsSinkWrapper observes every record that reaches the output sink
// through the OpenTelemetry adapter before delegating to the wrapped sink.
type otelMetricsSinkWrapper struct {
	stream.Sink
	metrics *sink.OTelMetrics
}

func (s *otelMetricsSinkWrapper) Emit(r stream.Record) error {
	_ = s.metrics.Emit(r)
	return s.Sink.Emit(r)
}

// EmitBatch implements stream.BatchSink so a batched stream still records
// each record exactly once.
func (s *otelMetricsSinkWrapper) EmitBatch(records []stream.Record) error {
	_ = s.metrics.EmitBatch(records)
	if batch, ok := s.Sink.(stream.BatchSink); ok {
		return batch.EmitBatch(records)
	}
	for _, r := range records {
		if err := s.Sink.Emit(r); err != nil {
			return err
		}
	}
	return nil
}

func (s *otelMetricsSinkWrapper) Flush() error { return s.Sink.Flush() }

func (s *otelMetricsSinkWrapper) Close() error {
	if closer, ok := s.Sink.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func (s *otelMetricsSinkWrapper) QueueDepth() int {
	if reporter, ok := s.Sink.(interface{ QueueDepth() int }); ok {
		return reporter.QueueDepth()
	}
	return 0
}
