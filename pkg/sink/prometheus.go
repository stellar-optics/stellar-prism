package sink

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/buildinfo"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

const defaultMetricsNamespace = "prism"

// defaultLatencyBuckets match Prometheus's own default histogram buckets,
// measured in seconds. Ledger latency is the delay between a ledger closing
// and prism emitting it.
var defaultLatencyBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// PrometheusOptions configures a Prometheus sink.
type PrometheusOptions struct {
	// Namespace prefixes every metric name. Empty uses "prism".
	Namespace string
	// Buckets are the ledger-latency histogram boundaries, in seconds. Empty
	// uses Prometheus's default buckets. The sink sorts them.
	Buckets []float64
	// ListenAddr, when set, starts an HTTP server exposing /metrics on this
	// address (":9090", "127.0.0.1:9090"). Empty leaves serving to the caller,
	// who can mount Handler instead.
	ListenAddr string
	// Now is the clock used for ledger latency. Tests set it; nil means
	// time.Now.
	Now func() time.Time
}

// Prometheus is a stream.Sink that keeps counters and a latency histogram in
// the Prometheus exposition format.
//
// It is dependency-free on purpose: the only metric families prism needs are
// three counters, one histogram and one gauge, and rendering the text format
// directly avoids pulling the Prometheus client into a CLI. Buckets are
// cumulative like any histograms, and output is deterministic so tests can
// assert on it.
type Prometheus struct {
	namespace string
	buckets   []float64
	now       func() time.Time
	lifecycle closeOnce

	mu             sync.Mutex
	records        map[string]uint64
	events         map[string]uint64
	errors         map[string]uint64
	dropped        map[string]uint64
	bucketCounts   []uint64
	latencySum     float64
	latencyCount   uint64
	lastLedger     uint32
	authRejections uint64
	authClients    map[authClientMetricKey]uint64

	// Events processed counts the records that reached this sink, which is
	// the throughput an operator watches during ingestion.
	eventsProcessed uint64
	// ledgerLag is how many ledgers the stream is behind the chain head, as
	// reported by the tailer after each poll.
	ledgerLag int64
	// queueDepth is how many records are buffered downstream and not yet
	// delivered.
	queueDepth int64
	// rpcLatency is the histogram of upstream RPC call durations.
	rpcLatencySum   float64
	rpcLatencyCount uint64
	rpcBuckets      []uint64

	// rpcInfo records the upstream RPC version metadata exposed on
	// prism_rpc_info.
	rpcVersion         string
	captiveCoreVersion string
	protocolVersion    uint32
	rpcInfoSet         bool

	// rpcEndpoints holds the latest per-endpoint pool head, lag, and state.
	rpcEndpoints []rpc.EndpointStatus

	// grpcDroppedRecords is the number of records dropped by gRPC subscribers
	// due to full queues.
	grpcDroppedRecords uint64
	// rpcEndpoint is the primary RPC endpoint reported on prism_rpc_info.
	rpcEndpoint string
	// health, when set, is aggregated into the same scrape so one
	// /metrics endpoint returns sink, health, runtime and process
	// metrics instead of two overlapping exporters.
	health *stream.HealthMonitor

	rateLimitWaits       uint64
	rateLimitWaitSeconds float64

	server *metricsServer
	// buildInfo is the build identity reported by prism_build_info. When
	// nil, the running binary's metadata is read from runtime/debug.
	buildInfo *buildinfo.Info
}

// NewPrometheus validates opts and builds the sink, starting the /metrics
// server when ListenAddr is set.
func NewPrometheus(opts PrometheusOptions) (*Prometheus, error) {
	namespace := opts.Namespace
	if namespace == "" {
		namespace = defaultMetricsNamespace
	}
	if !validMetricName(namespace) {
		return nil, fmt.Errorf("prometheus: %q is not a valid metric namespace", opts.Namespace)
	}

	buckets := append([]float64(nil), opts.Buckets...)
	if len(buckets) == 0 {
		buckets = append([]float64(nil), defaultLatencyBuckets...)
	}
	for _, b := range buckets {
		if math.IsNaN(b) || math.IsInf(b, 0) || b <= 0 {
			return nil, fmt.Errorf("prometheus: bucket %v must be a positive number", b)
		}
	}
	sort.Float64s(buckets)

	now := opts.Now
	if now == nil {
		now = time.Now
	}

	p := &Prometheus{
		namespace:    namespace,
		buckets:      buckets,
		now:          now,
		records:      make(map[string]uint64),
		events:       make(map[string]uint64),
		errors:       make(map[string]uint64),
		dropped:      make(map[string]uint64),
		bucketCounts: make([]uint64, len(buckets)+1), // last bucket is +Inf
		rpcBuckets:   make([]uint64, len(buckets)+1),
	}

	if opts.ListenAddr != "" {
		server, err := startMetricsServer(opts.ListenAddr, p.Handler())
		if err != nil {
			return nil, err
		}
		p.server = server
	}
	return p, nil
}

// Emit implements stream.Sink.
func (p *Prometheus) Emit(r stream.Record) error {
	if err := p.lifecycle.checkOpen("prometheus"); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	p.observeLocked(r)
	p.eventsProcessed++
	return nil
}

// EmitBatch implements stream.BatchSink, taking the lock once per batch.
func (p *Prometheus) EmitBatch(records []stream.Record) error {
	if err := p.lifecycle.checkOpen("prometheus"); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, r := range records {
		p.observeLocked(r)
	}
	p.eventsProcessed += uint64(len(records))
	return nil
}

// SetBuildInfo sets the build metadata reported by prism_build_info.
func (p *Prometheus) SetBuildInfo(info buildinfo.Info) {
	p.mu.Lock()
	p.buildInfo = &info
	p.mu.Unlock()
}

// SetLedgerLag records how many ledgers the stream is behind the chain head.
// It is called from the tailer's progress hook, so a scrape always shows the
// lag of the most recent poll even when no record was emitted.
func (p *Prometheus) SetLedgerLag(ledgers int64) {
	if ledgers < 0 {
		ledgers = 0
	}
	p.mu.Lock()
	p.ledgerLag = ledgers
	p.mu.Unlock()
}

// SetQueueDepth records how many records are buffered but not yet delivered.
func (p *Prometheus) SetQueueDepth(depth int64) {
	if depth < 0 {
		depth = 0
	}
	p.mu.Lock()
	p.queueDepth = depth
	p.mu.Unlock()
}

// SetRPCInfo records the upstream RPC version, captive-core version, and
// protocol version exposed as labels on the prism_rpc_info gauge.
func (p *Prometheus) SetRPCInfo(rpcVersion, captiveCoreVersion string, protocolVersion uint32) {
	p.mu.Lock()
	p.rpcVersion = rpcVersion
	p.captiveCoreVersion = captiveCoreVersion
	p.protocolVersion = protocolVersion
	p.rpcInfoSet = true
	p.mu.Unlock()
}

// SetHealthMonitor aggregates the health monitor's metrics into this
// sink's scrape. The health server keeps serving /healthz and /readyz;
// its /metrics remains for compatibility but the consolidated endpoint
// is the one to scrape.
func (p *Prometheus) SetHealthMonitor(m *stream.HealthMonitor) {
	p.mu.Lock()
	p.health = m
	p.mu.Unlock()
}

// SetRPCEndpoint records the primary RPC endpoint reported as the
// endpoint label on prism_rpc_info. Callers redact credentials first.
func (p *Prometheus) SetRPCEndpoint(endpoint string) {
	p.mu.Lock()
	p.rpcEndpoint = endpoint
	p.mu.Unlock()
}

// SetRPCEndpoints records the latest per-endpoint ledger head, lag, and state
// snapshot from an RPC failover pool.
func (p *Prometheus) SetRPCEndpoints(statuses []rpc.EndpointStatus) {
	copied := make([]rpc.EndpointStatus, len(statuses))
	copy(copied, statuses)
	p.mu.Lock()
	p.rpcEndpoints = copied
	p.mu.Unlock()
}

// ObserveRPCLatency records the duration of one upstream RPC call in the
// prism_rpc_latency_seconds histogram.
func (p *Prometheus) ObserveRPCLatency(d time.Duration) {
	seconds := d.Seconds()
	if seconds < 0 {
		seconds = 0
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.rpcLatencySum += seconds
	p.rpcLatencyCount++
	start := sort.SearchFloat64s(p.buckets, seconds)
	for i := start; i < len(p.rpcBuckets); i++ {
		p.rpcBuckets[i]++
	}
}

// Flush implements stream.Sink. Metrics are kept in memory, so there is
// nothing to flush.
func (p *Prometheus) Flush() error { return nil }

// RecordError counts an error by stage ("rpc", "sink", ...).
//
// The sink cannot see failures in the tailer or in another fanout branch, so
// the CLI calls this from its retry and batch-error hooks.
func (p *Prometheus) RecordError(stage string) {
	if stage == "" {
		stage = "unknown"
	}
	p.mu.Lock()
	p.errors[stage]++
	p.mu.Unlock()
}

// RecordDropped counts a record discarded by a sink that cannot store its
// kind, labelled by the record kind.
func (p *Prometheus) RecordDropped(kind string) {
	if kind == "" {
		kind = "unknown"
	}
	p.mu.Lock()
	p.dropped[kind]++
	p.mu.Unlock()
}

type authClientMetricKey struct {
	clientID  string
	transport string
	outcome   string
}

// RecordAuthClient counts one authenticated, rejected, rate-limited, or
// scope-denied subscriber request by client ID, transport, and outcome.
func (p *Prometheus) RecordAuthClient(clientID, transport, outcome string) {
	if clientID == "" {
		clientID = "anonymous"
	}
	p.mu.Lock()
	if p.authClients == nil {
		p.authClients = make(map[authClientMetricKey]uint64)
	}
	p.authClients[authClientMetricKey{clientID: clientID, transport: transport, outcome: outcome}]++
	p.mu.Unlock()
}

// RecordAuthRejection counts one rejected unauthenticated subscriber request
// on a served SSE, WebSocket or gRPC endpoint.
func (p *Prometheus) RecordAuthRejection() {
	p.mu.Lock()
	p.authRejections++
	p.mu.Unlock()
}

// SetGRPCDroppedRecords records the number of records dropped by gRPC
// subscribers due to full queues.
func (p *Prometheus) SetGRPCDroppedRecords(n uint64) {
	p.mu.Lock()
	p.grpcDroppedRecords = n
	p.mu.Unlock()
}

// RecordRateLimitWait records a Retry-After backoff wait triggered by an HTTP
// 429 response from an upstream RPC server.
func (p *Prometheus) RecordRateLimitWait(d time.Duration) {
	secs := d.Seconds()
	if secs < 0 {
		secs = 0
	}
	p.mu.Lock()
	p.rateLimitWaits++
	p.rateLimitWaitSeconds += secs
	p.mu.Unlock()
}

// PrometheusPath is where the metrics server is documented to serve the
// exposition (docs/api/openapi.yaml). Handler answers on any path.
const PrometheusPath = "/metrics"

// Handler returns an http.Handler serving the metrics in the Prometheus text
// exposition format at any path.
func (p *Prometheus) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		if _, err := w.Write([]byte(p.gather())); err != nil {
			return
		}
	})
}

// Addr returns the bound /metrics address, or "" when no server is running.
func (p *Prometheus) Addr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.server == nil {
		return ""
	}
	return p.server.Addr()
}

// Close stops the metrics server. It is safe to call more than once.
func (p *Prometheus) Close() error {
	if !p.lifecycle.markClosed() {
		return nil
	}
	p.mu.Lock()
	server := p.server
	p.server = nil
	p.mu.Unlock()

	if server == nil {
		return nil
	}
	return server.Close()
}

func (p *Prometheus) observeLocked(r stream.Record) {
	p.records[string(r.Kind)]++
	if r.Event != nil {
		eventType := r.Event.Type
		if eventType == "" {
			eventType = "unknown"
		}
		p.events[eventType]++
	}

	if r.Sequence > p.lastLedger {
		p.lastLedger = r.Sequence
	}

	if r.Time.IsZero() {
		return
	}
	seconds := p.now().Sub(r.Time).Seconds()
	if seconds < 0 {
		seconds = 0
	}
	p.latencySum += seconds
	p.latencyCount++
	// Every bucket whose upper bound is >= the observation counts it, and the
	// +Inf bucket counts every observation.
	start := sort.SearchFloat64s(p.buckets, seconds)
	for i := start; i < len(p.bucketCounts); i++ {
		p.bucketCounts[i]++
	}
}

func (p *Prometheus) gather() string {
	p.mu.Lock()
	defer p.mu.Unlock()

	var b strings.Builder

	writeCounter := func(name, help string, values map[string]uint64) {
		if len(values) == 0 {
			return
		}
		fmt.Fprintf(&b, "# HELP %s %s\n", name, help)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		for _, label := range sortedKeys(values) {
			fmt.Fprintf(&b, "%s{kind=%s} %d\n", name, promQuote(label), values[label])
		}
	}

	writeCounter(p.namespace+"_records_total", "Records emitted by prism.", p.records)
	writeCounter(p.namespace+"_records_dropped_total", "Records dropped because a sink cannot store them.", p.dropped)

	// The events counter labels by event type rather than "kind", so it needs
	// its own label name.
	if len(p.events) > 0 {
		name := p.namespace + "_events_total"
		fmt.Fprintf(&b, "# HELP %s Soroban events emitted, by event type.\n", name)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		for _, eventType := range sortedKeys(p.events) {
			fmt.Fprintf(&b, "%s{type=%s} %d\n", name, promQuote(eventType), p.events[eventType])
		}
	}

	if len(p.errors) > 0 {
		name := p.namespace + "_errors_total"
		fmt.Fprintf(&b, "# HELP %s Errors observed while streaming, by stage.\n", name)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		for _, stage := range sortedKeys(p.errors) {
			fmt.Fprintf(&b, "%s{stage=%s} %d\n", name, promQuote(stage), p.errors[stage])
		}
	}

	if p.authRejections > 0 {
		name := p.namespace + "_auth_rejections_total"
		fmt.Fprintf(&b, "# HELP %s Rejected unauthenticated subscriber requests.\n", name)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		fmt.Fprintf(&b, "%s %d\n", name, p.authRejections)
	}

	{
		name := p.namespace + "_grpc_dropped_records_total"
		fmt.Fprintf(&b, "# HELP %s Records dropped by gRPC subscribers due to full queues.\n", name)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		fmt.Fprintf(&b, "%s %d\n", name, p.grpcDroppedRecords)
	}

	if p.rateLimitWaits > 0 {
		waitsName := p.namespace + "_rpc_rate_limit_waits_total"
		fmt.Fprintf(&b, "# HELP %s Rate-limit waits triggered by upstream Retry-After responses.\n", waitsName)
		fmt.Fprintf(&b, "# TYPE %s counter\n", waitsName)
		fmt.Fprintf(&b, "%s %d\n", waitsName, p.rateLimitWaits)

		secsName := p.namespace + "_rpc_rate_limit_wait_seconds_total"
		fmt.Fprintf(&b, "# HELP %s Cumulative seconds spent waiting on upstream Retry-After hints.\n", secsName)
		fmt.Fprintf(&b, "# TYPE %s counter\n", secsName)
		fmt.Fprintf(&b, "%s %s\n", secsName, formatFloat(p.rateLimitWaitSeconds))
	}

	if len(p.authClients) > 0 {
		name := p.namespace + "_auth_requests_total"
		fmt.Fprintf(&b, "# HELP %s Subscriber authorization outcomes by client_id, transport, and outcome.\n", name)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		keys := make([]authClientMetricKey, 0, len(p.authClients))
		for k := range p.authClients {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].clientID != keys[j].clientID {
				return keys[i].clientID < keys[j].clientID
			}
			if keys[i].transport != keys[j].transport {
				return keys[i].transport < keys[j].transport
			}
			return keys[i].outcome < keys[j].outcome
		})
		for _, k := range keys {
			fmt.Fprintf(&b, "%s{client_id=%s,transport=%s,outcome=%s} %d\n",
				name, promQuote(k.clientID), promQuote(k.transport), promQuote(k.outcome), p.authClients[k])
		}
	}

	if p.rateLimitWaits > 0 {
		waitsName := p.namespace + "_rpc_rate_limit_waits_total"
		fmt.Fprintf(&b, "# HELP %s Rate-limit waits triggered by upstream Retry-After responses.\n", waitsName)
		fmt.Fprintf(&b, "# TYPE %s counter\n", waitsName)
		fmt.Fprintf(&b, "%s %d\n", waitsName, p.rateLimitWaits)

		secsName := p.namespace + "_rpc_rate_limit_wait_seconds_total"
		fmt.Fprintf(&b, "# HELP %s Cumulative seconds spent waiting on upstream Retry-After hints.\n", secsName)
		fmt.Fprintf(&b, "# TYPE %s counter\n", secsName)
		fmt.Fprintf(&b, "%s %s\n", secsName, formatFloat(p.rateLimitWaitSeconds))
	}

	latency := p.namespace + "_ledger_latency_seconds"
	fmt.Fprintf(&b, "# HELP %s Delay between a ledger closing and prism emitting it.\n", latency)
	fmt.Fprintf(&b, "# TYPE %s histogram\n", latency)
	for i, boundary := range p.buckets {
		fmt.Fprintf(&b, "%s_bucket{le=%q} %d\n", latency, formatFloat(boundary), p.bucketCounts[i])
	}
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", latency, p.bucketCounts[len(p.buckets)])
	fmt.Fprintf(&b, "%s_sum %s\n", latency, formatFloat(p.latencySum))
	fmt.Fprintf(&b, "%s_count %d\n", latency, p.latencyCount)

	sequence := p.namespace + "_ledger_sequence"
	fmt.Fprintf(&b, "# HELP %s Highest ledger sequence emitted.\n", sequence)
	fmt.Fprintf(&b, "# TYPE %s gauge\n", sequence)
	fmt.Fprintf(&b, "%s %d\n", sequence, p.lastLedger)

	// The families below are the operational health surface documented for
	// scraping: throughput, ledger lag, RPC latency and buffered work. They
	// are always present, including at zero, so a dashboard does not have to
	// special-case a stream that has not emitted yet.
	processed := p.namespace + "_events_processed_total"
	fmt.Fprintf(&b, "# HELP %s Records processed by the event pipeline.\n", processed)
	fmt.Fprintf(&b, "# TYPE %s counter\n", processed)
	fmt.Fprintf(&b, "%s %d\n", processed, p.eventsProcessed)

	lag := p.namespace + "_ledger_lag_ledgers"
	fmt.Fprintf(&b, "# HELP %s Ledgers between the stream position and the chain head.\n", lag)
	fmt.Fprintf(&b, "# TYPE %s gauge\n", lag)
	fmt.Fprintf(&b, "%s %d\n", lag, p.ledgerLag)

	rpcLatency := p.namespace + "_rpc_latency_seconds"
	fmt.Fprintf(&b, "# HELP %s Duration of upstream RPC calls.\n", rpcLatency)
	fmt.Fprintf(&b, "# TYPE %s histogram\n", rpcLatency)
	for i, boundary := range p.buckets {
		fmt.Fprintf(&b, "%s_bucket{le=%q} %d\n", rpcLatency, formatFloat(boundary), p.rpcBuckets[i])
	}
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", rpcLatency, p.rpcBuckets[len(p.buckets)])
	fmt.Fprintf(&b, "%s_sum %s\n", rpcLatency, formatFloat(p.rpcLatencySum))
	fmt.Fprintf(&b, "%s_count %d\n", rpcLatency, p.rpcLatencyCount)

	queue := p.namespace + "_queue_depth"
	fmt.Fprintf(&b, "# HELP %s Records buffered but not yet delivered.\n", queue)
	fmt.Fprintf(&b, "# TYPE %s gauge\n", queue)
	fmt.Fprintf(&b, "%s %d\n", queue, p.queueDepth)

	info := buildinfo.Read("")
	if p.buildInfo != nil {
		info = *p.buildInfo
	}
	build := p.namespace + "_build_info"
	fmt.Fprintf(&b, "# HELP %s Build identity of the running prism binary.\n", build)
	fmt.Fprintf(&b, "# TYPE %s gauge\n", build)
	fmt.Fprintf(&b, "%s{version=%s,commit=%s,modified=%s,goversion=%s,go_version=%s,go_stellar_sdk=%s,stellar_xdr_lens=%s} 1\n",
		build,
		promQuote(info.Version),
		promQuote(info.Commit),
		promQuote(strconv.FormatBool(info.Modified)),
		promQuote(info.GoVersion),
		promQuote(info.GoVersion),
		promQuote(info.StellarGoSDK),
		promQuote(info.StellarXDRLens))

	if p.rpcInfoSet {
		rpcInfo := p.namespace + "_rpc_info"
		fmt.Fprintf(&b, "# HELP %s RPC server version, captive-core version and protocol version.\n", rpcInfo)
		fmt.Fprintf(&b, "# TYPE %s gauge\n", rpcInfo)
		fmt.Fprintf(&b, "%s{endpoint=%s,rpc_version=%s,captive_core_version=%s,protocol_version=%s} 1\n",
			rpcInfo,
			promQuote(p.rpcEndpoint),
			promQuote(p.rpcVersion),
			promQuote(p.captiveCoreVersion),
			promQuote(strconv.FormatUint(uint64(p.protocolVersion), 10)),
		)
	}

	if len(p.rpcEndpoints) > 0 {
		eps := make([]rpc.EndpointStatus, len(p.rpcEndpoints))
		copy(eps, p.rpcEndpoints)
		sort.Slice(eps, func(i, j int) bool { return eps[i].URL < eps[j].URL })

		headMetric := p.namespace + "_rpc_endpoint_latest_ledger"
		fmt.Fprintf(&b, "# HELP %s Latest ledger reported by each pooled RPC endpoint.\n", headMetric)
		fmt.Fprintf(&b, "# TYPE %s gauge\n", headMetric)
		for _, ep := range eps {
			fmt.Fprintf(&b, "%s{endpoint=%s} %d\n", headMetric, promQuote(ep.URL), ep.LatestLedger)
		}

		lagMetric := p.namespace + "_rpc_endpoint_lag_ledgers"
		fmt.Fprintf(&b, "# HELP %s Ledgers each pooled RPC endpoint trails the best known chain head.\n", lagMetric)
		fmt.Fprintf(&b, "# TYPE %s gauge\n", lagMetric)
		for _, ep := range eps {
			fmt.Fprintf(&b, "%s{endpoint=%s} %d\n", lagMetric, promQuote(ep.URL), ep.Lag)
		}

		stateMetric := p.namespace + "_rpc_endpoint_state"
		fmt.Fprintf(&b, "# HELP %s Current routing state of each pooled RPC endpoint (1 for active state, 0 otherwise).\n", stateMetric)
		fmt.Fprintf(&b, "# TYPE %s gauge\n", stateMetric)
		allStates := []rpc.EndpointState{
			rpc.EndpointStateHealthy,
			rpc.EndpointStateLagging,
			rpc.EndpointStateUnhealthy,
		}
		for _, ep := range eps {
			for _, st := range allStates {
				v := 0
				if ep.State == st {
					v = 1
				}
				fmt.Fprintf(&b, "%s{endpoint=%s,state=%s} %d\n", stateMetric, promQuote(ep.URL), promQuote(string(st)), v)
			}
		}
	}

	if p.health != nil {
		// The sink's rpc_info carries the endpoint label, so the health
		// copy is dropped when both are known; no family is emitted twice.
		if p.rpcInfoSet {
			b.WriteString(p.health.MetricsTextWithoutRPCInfo(p.namespace))
		} else {
			b.WriteString(p.health.MetricsText(p.namespace))
		}
	}
	writeRuntimeMetrics(&b)

	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// promQuote renders a label value with the escaping the exposition format
// defines: backslash, double quote and newline. Unlike fmt's %q it leaves
// ordinary UTF-8 alone and never emits \x escapes, which Prometheus would
// reject.
func promQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// validMetricName accepts the Prometheus name grammar. A namespace is used as
// a prefix, so it must not contain a label or brace.
func validMetricName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r == '_', r == ':':
		case i > 0 && r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return true
}

// metricsServer owns a listener and the goroutine serving it, so Close leaves
// nothing running.
type metricsServer struct {
	listener net.Listener
	server   *http.Server
	done     chan struct{}

	mu       sync.Mutex
	serveErr error
}

func startMetricsServer(addr string, handler http.Handler) (*metricsServer, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("prometheus: listening on %s: %w", addr, err)
	}

	s := &metricsServer{
		listener: listener,
		server: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
		},
		done: make(chan struct{}),
	}
	go func() {
		defer close(s.done)
		if err := s.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.mu.Lock()
			s.serveErr = err
			s.mu.Unlock()
		}
	}()
	return s, nil
}

func (s *metricsServer) Addr() string {
	return s.listener.Addr().String()
}

func (s *metricsServer) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	shutdownErr := s.server.Shutdown(ctx)
	<-s.done

	s.mu.Lock()
	serveErr := s.serveErr
	s.mu.Unlock()
	return errors.Join(shutdownErr, serveErr)
}
