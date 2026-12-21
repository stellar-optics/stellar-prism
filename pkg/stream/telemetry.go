package stream

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const (
	// TracerName is the instrumentation scope every prism span is created
	// under, so a collector can filter prism's spans from a shared pipeline.
	TracerName = "github.com/stellar-optics/stellar-prism"
	// ServiceName is the resource service.name prism reports with its spans
	// and metrics.
	ServiceName = "prism"
	// defaultOTLPPath is the OTLP/HTTP traces path used when an endpoint
	// carries no path of its own.
	defaultOTLPPath = "/v1/traces"
	// defaultOTLPMetricsPath is the OTLP/HTTP metrics path used when an
	// endpoint carries no path of its own.
	defaultOTLPMetricsPath = "/v1/metrics"
)

// TelemetryOptions configures OpenTelemetry trace and metric export.
type TelemetryOptions struct {
	// Endpoint is the OTLP/HTTP collector URL. Empty disables telemetry.
	Endpoint string
	// SampleRate is the fraction of traces to keep, between 0 and 1.
	SampleRate float64
	// Metrics enables the OTLP/HTTP metrics exporter alongside traces.
	Metrics bool
	// Version is reported as service.version on spans and metrics.
	Version string
	// Network is reported as the network resource attribute.
	Network string
}

// Tracer returns the tracer prism's spans are created with. Calling it is
// cheap, and it deliberately reads the global provider on every call so a
// provider installed after package initialisation is honoured.
func Tracer() trace.Tracer { return otel.Tracer(TracerName) }

// NewTelemetryResource builds the resource shared by traces and metrics.
// Every prism signal carries service.name=prism, plus service.version and
// the Stellar network when they are known.
func NewTelemetryResource(version, network string) (*resource.Resource, error) {
	attrs := []attribute.KeyValue{
		attribute.String("service.name", ServiceName),
	}
	if strings.TrimSpace(version) != "" {
		attrs = append(attrs, attribute.String("service.version", version))
	}
	if strings.TrimSpace(network) != "" {
		attrs = append(attrs, attribute.String("network", network))
	}
	res, err := resource.Merge(
		resource.Default(),
		resource.NewSchemaless(attrs...),
	)
	if err != nil {
		return nil, fmt.Errorf("building OpenTelemetry resource: %w", err)
	}
	return res, nil
}

// InitTelemetry installs an OTLP/HTTP trace provider and returns the function
// that flushes and shuts it down.
//
// An empty endpoint disables tracing and returns a no-op shutdown function, so
// a run without --otel-endpoint pays nothing beyond a few attribute lookups.
// The sample rate is always validated: a nonsensical value is a configuration
// mistake whether or not tracing is switched on.
//
// endpoint may be a full URL (for example
// http://collector:4318/v1/traces, or an https collector URL) or a bare
// host:port, which is treated as plaintext HTTP.
func InitTelemetry(ctx context.Context, endpoint string, sampleRate float64) (func(context.Context) error, error) {
	return InitTelemetryWithOptions(ctx, TelemetryOptions{
		Endpoint:   endpoint,
		SampleRate: sampleRate,
	})
}

// InitTelemetryWithOptions installs OTLP/HTTP trace and, when requested,
// metric providers and returns one function that flushes and shuts both down.
// Traces and metrics share the same resource attributes.
func InitTelemetryWithOptions(ctx context.Context, opts TelemetryOptions) (func(context.Context) error, error) {
	if err := validateSampleRate(opts.SampleRate); err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.Endpoint) == "" {
		return func(context.Context) error { return nil }, nil
	}
	res, err := NewTelemetryResource(opts.Version, opts.Network)
	if err != nil {
		return nil, err
	}
	traceExporter, err := newOTLPTraceExporter(ctx, opts.Endpoint)
	if err != nil {
		return nil, err
	}
	shutdownTrace, err := installTracer(traceExporter, opts.SampleRate, res)
	if err != nil {
		return nil, err
	}

	if !opts.Metrics {
		return shutdownTrace, nil
	}

	metricExporter, err := newOTLPMetricExporter(ctx, opts.Endpoint)
	if err != nil {
		_ = shutdownTrace(ctx)
		return nil, err
	}
	metricReader := metric.NewPeriodicReader(metricExporter)
	shutdownMetrics, err := installMeter(metricReader, res)
	if err != nil {
		_ = metricReader.Shutdown(ctx)
		_ = shutdownTrace(ctx)
		return nil, err
	}
	return func(shutdownCtx context.Context) error {
		return errors.Join(shutdownMetrics(shutdownCtx), shutdownTrace(shutdownCtx))
	}, nil
}

// InstallTelemetry makes a tracer provider around exporter the process-wide
// provider.
//
// It is exported so tests and embedders can install an in-memory exporter, or
// one of their own, instead of an OTLP one. The returned function flushes
// buffered spans before shutting the provider down, so spans produced shortly
// before exit are not lost.
func InstallTelemetry(exporter sdktrace.SpanExporter, sampleRate float64) (func(context.Context) error, error) {
	if err := validateSampleRate(sampleRate); err != nil {
		return nil, err
	}
	if exporter == nil {
		return nil, fmt.Errorf("OpenTelemetry exporter is nil")
	}
	res, err := NewTelemetryResource("", "")
	if err != nil {
		return nil, err
	}
	return installTracer(exporter, sampleRate, res)
}

// InstallMetrics makes a meter provider around reader the process-wide
// provider, reporting the given version and network resource attributes.
// The returned function flushes the reader and shuts the provider down.
// It is exported so tests can install an in-memory reader.
func InstallMetrics(reader metric.Reader, version, network string) (func(context.Context) error, error) {
	if reader == nil {
		return nil, fmt.Errorf("OpenTelemetry metric reader is nil")
	}
	res, err := NewTelemetryResource(version, network)
	if err != nil {
		return nil, err
	}
	return installMeter(reader, res)
}

func installTracer(exporter sdktrace.SpanExporter, sampleRate float64, res *resource.Resource) (func(context.Context) error, error) {
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRate))),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(provider)
	return provider.Shutdown, nil
}

func installMeter(reader metric.Reader, res *resource.Resource) (func(context.Context) error, error) {
	provider := metric.NewMeterProvider(
		metric.WithReader(reader),
		metric.WithResource(res),
	)
	otel.SetMeterProvider(provider)
	return provider.Shutdown, nil
}

func validateSampleRate(sampleRate float64) error {
	if math.IsNaN(sampleRate) || sampleRate < 0 || sampleRate > 1 {
		return fmt.Errorf("OpenTelemetry sample rate must be between 0 and 1, got %v", sampleRate)
	}
	return nil
}

// newOTLPTraceExporter builds the OTLP/HTTP exporter for endpoint. It does not
// connect: the exporter batches spans and opens connections lazily, so an
// unreachable collector degrades tracing rather than the stream.
func newOTLPTraceExporter(ctx context.Context, endpoint string) (sdktrace.SpanExporter, error) {
	endpointSpec, err := parseOTLPEndpoint(endpoint, defaultOTLPPath, false)
	if err != nil {
		return nil, err
	}
	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(endpointSpec.host),
		otlptracehttp.WithURLPath(endpointSpec.path),
	}
	if endpointSpec.insecure {
		opts = append(opts, otlptracehttp.WithInsecure())
	}
	return otlptracehttp.New(ctx, opts...)
}

// newOTLPMetricExporter builds the OTLP/HTTP metrics exporter for endpoint.
// It accepts the same endpoint forms as traces: a bare host:port, a base URL
// (which gets /v1/metrics), or a full URL. A /v1/traces path is rewritten to
// /v1/metrics so one --otel-endpoint serves both signals.
func newOTLPMetricExporter(ctx context.Context, endpoint string) (metric.Exporter, error) {
	endpointSpec, err := parseOTLPEndpoint(endpoint, defaultOTLPMetricsPath, true)
	if err != nil {
		return nil, err
	}
	opts := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(endpointSpec.host),
		otlpmetrichttp.WithURLPath(endpointSpec.path),
	}
	if endpointSpec.insecure {
		opts = append(opts, otlpmetrichttp.WithInsecure())
	}
	return otlpmetrichttp.New(ctx, opts...)
}

type otlpEndpoint struct {
	host     string
	path     string
	insecure bool
}

func parseOTLPEndpoint(endpoint, defaultPath string, metrics bool) (otlpEndpoint, error) {
	raw := strings.TrimSpace(endpoint)
	if raw == "" {
		return otlpEndpoint{}, fmt.Errorf("OpenTelemetry endpoint is empty")
	}

	// A bare host:port is the common local-collector form. url.Parse reads
	// "localhost:4318" as a scheme-qualified opaque URL, so it is handled
	// before parsing.
	if !strings.Contains(raw, "://") {
		return otlpEndpoint{host: raw, path: defaultPath, insecure: true}, nil
	}

	u, err := url.Parse(raw)
	if err != nil {
		return otlpEndpoint{}, fmt.Errorf("parsing OpenTelemetry endpoint %q: %w", raw, err)
	}
	if u.Host == "" {
		return otlpEndpoint{}, fmt.Errorf("OpenTelemetry endpoint %q has no host", raw)
	}

	path := u.Path
	if path == "" || path == "/" {
		path = defaultPath
	}
	if metrics && path == defaultOTLPPath {
		path = defaultOTLPMetricsPath
	}
	if u.RawQuery != "" {
		path += "?" + u.RawQuery
	}

	result := otlpEndpoint{host: u.Host, path: path}
	switch u.Scheme {
	case "http":
		result.insecure = true
	case "https":
		// The exporter's default transport is TLS, which is what an https
		// collector needs.
	default:
		return otlpEndpoint{}, fmt.Errorf("unsupported OpenTelemetry endpoint scheme %q, want http or https", u.Scheme)
	}
	return result, nil
}

// RecordSpanError marks a span as failed. RecordError alone only attaches an
// exception event in the Go SDK; setting the status as well is what lets a
// collector filter for failed sink writes or failed polls.
func RecordSpanError(span trace.Span, err error) {
	if span == nil || err == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// RecordAttributes returns the span attributes that identify a record: the
// ledger it belongs to, the contract and event type when it is an event, and
// the transaction hash when one is known.
//
// Empty values are omitted rather than recorded as "", so a collector query on
// contract.id selects only spans for contract events.
func RecordAttributes(r Record) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.Int64("ledger.sequence", int64(r.Sequence)),
		attribute.String("record.kind", string(r.Kind)),
	}
	if r.ID != "" {
		attrs = append(attrs, attribute.String("record.id", r.ID))
	}

	var contractID, eventType, txHash string
	if r.Event != nil {
		contractID, eventType, txHash = r.Event.ContractID, r.Event.Type, r.Event.TxHash
	}
	if r.Transaction != nil && txHash == "" {
		txHash = r.Transaction.Hash
	}
	if eventType != "" {
		attrs = append(attrs, attribute.String("event.type", eventType))
	}
	if contractID != "" {
		attrs = append(attrs, attribute.String("contract.id", contractID))
	}
	if txHash != "" {
		attrs = append(attrs, attribute.String("transaction.hash", txHash))
	}
	return attrs
}
