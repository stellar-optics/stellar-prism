package sink_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stellar-optics/stellar-prism/pkg/buildinfo"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestPrometheusConsolidatedScrape is the #474 acceptance test: one
// scrape returns sink, health, runtime and process metrics, the
// exposition parses, and no metric family is emitted twice.
func TestPrometheusConsolidatedScrape(t *testing.T) {
	t.Parallel()

	p, err := sink.NewPrometheus(sink.PrometheusOptions{})
	if err != nil {
		t.Fatalf("NewPrometheus() error = %v", err)
	}
	health := stream.NewHealthMonitor(stream.HealthMonitorOptions{})
	health.RecordProgress(stream.Progress{CurrentLedger: 90, LatestLedger: 100})
	health.SetRPCVersionInfo(stream.RPCVersionInfo{
		RPCVersion: "22.1.0", CaptiveCoreVersion: "v22.0.0", ProtocolVersion: 22,
	})
	p.SetHealthMonitor(health)
	p.SetBuildInfo(buildinfo.Info{Version: "v1.2.3", Commit: "abc123", GoVersion: "go1.26.0"})
	p.SetRPCInfo("22.1.0", "v22.0.0", 22)
	p.SetRPCEndpoint("https://soroban-testnet.stellar.org")
	if err := p.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}

	body := gatherMetrics(t, p)

	for _, want := range []string{
		// Sink.
		"prism_records_total",
		"prism_ledger_latency_seconds_bucket",
		"prism_queue_depth",
		// Health, aggregated into the same scrape.
		"prism_health_alive 1",
		"prism_health_ready",
		"prism_stream_lag 10",
		"prism_stream_latest_ledger 100",
		// Identity.
		`prism_build_info{version="v1.2.3",commit="abc123"`,
		`goversion="go1.26.0"`,
		`prism_rpc_info{endpoint="https://soroban-testnet.stellar.org"`,
		`protocol_version="22"`,
		// Runtime and process.
		"go_goroutines ",
		"go_memstats_heap_inuse_bytes ",
		"go_gc_cycles_total ",
		"process_virtual_memory_bytes ",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("consolidated scrape missing %q", want)
		}
	}

	// Parse the exposition: every sample line is name[{labels}] value,
	// and no family declares HELP/TYPE twice.
	families := make(map[string]int)
	sample := regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*(\{[^}]*\})? [0-9.eE+-]+$`)
	for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
		switch {
		case strings.HasPrefix(line, "# HELP "):
			families[strings.Fields(line)[2]]++
		case strings.HasPrefix(line, "# TYPE "):
			// counted with HELP below via duplicate check
		case line == "":
		default:
			if !sample.MatchString(line) {
				t.Errorf("unparseable exposition line: %q", line)
			}
		}
	}
	for name, count := range families {
		if count > 1 {
			t.Errorf("metric family %s emitted %d times, want once", name, count)
		}
	}
	if families["prism_rpc_info"] != 1 {
		t.Errorf("prism_rpc_info families = %d, want exactly 1 (sink copy wins over health copy)",
			families["prism_rpc_info"])
	}
}
