package sink_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestElasticsearchSinkBulkUsesDailyIndexAndRecordID(t *testing.T) {
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_bulk" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "ApiKey test-key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		data, _ := io.ReadAll(r.Body)
		body = string(data)
		_, _ = w.Write([]byte(`{"errors":false,"items":[]}`))
	}))
	defer server.Close()
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: server.URL, Index: "stellar-events", APIKey: "test-key", BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 10, 22, 23, 0, 0, 0, time.FixedZone("late", -5*3600))
	if err := s.Emit(stream.Record{ID: "fixed-id", Time: day, Kind: stream.KindEvent}); err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "next", Time: day, Kind: stream.KindEvent}); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(body), "\n")
	if len(lines) != 4 {
		t.Fatalf("bulk lines = %d, want 4: %q", len(lines), body)
	}
	var action map[string]map[string]string
	if err := json.Unmarshal([]byte(lines[0]), &action); err != nil {
		t.Fatal(err)
	}
	if action["index"]["_id"] != "fixed-id" || action["index"]["_index"] != "stellar-events-2026.10.23" {
		t.Errorf("action = %#v", action)
	}
}

func TestElasticsearchSinkRetainsBatchAfterFailure(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer server.Close()
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: server.URL, Index: "events", BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "one", Kind: stream.KindEvent}); err == nil {
		t.Fatal("first Emit error = nil")
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush retry error = %v", err)
	}
	if calls != 2 {
		t.Errorf("calls = %d, want 2", calls)
	}
}

func TestElasticsearchSinkParsesLargeBulkResponse(t *testing.T) {
	padding := strings.Repeat("x", 70<<10)
	var requestID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		var action map[string]map[string]string
		_ = json.Unmarshal([]byte(lines[0]), &action)
		requestID = action["index"]["_id"]
		_, _ = w.Write([]byte(`{"took":1,"errors":true,"note":"` + padding + `","items":[{"index":{"_id":"a","status":201}},{"index":{"_id":"b","status":201}}]}`))
	}))
	defer server.Close()
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: server.URL, Index: "events", BatchSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "a", Kind: stream.KindEvent}); err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "b", Kind: stream.KindEvent}); err != nil {
		t.Fatalf("Emit with a >64KiB 2xx-item response failed: %v", err)
	}
	if requestID != "a" {
		t.Fatalf("first record id = %q", requestID)
	}
	stats := s.Stats()
	if stats.Indexed != 2 || stats.Retriable != 0 || stats.DeadLettered != 0 {
		t.Fatalf("stats = %+v, want 2 indexed", stats)
	}
}

func TestElasticsearchSinkHandlesPerItemFailures(t *testing.T) {
	calls := 0
	var retriedIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		data, _ := io.ReadAll(r.Body)
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		retriedIDs = nil
		for i := 0; i < len(lines); i += 2 {
			var action map[string]map[string]string
			_ = json.Unmarshal([]byte(lines[i]), &action)
			retriedIDs = append(retriedIDs, action["index"]["_id"])
		}
		if calls == 1 {
			_, _ = w.Write([]byte(`{"errors":true,"items":[{"index":{"status":201}},{"index":{"status":429,"error":{"type":"es_rejected_execution_exception","reason":"busy"}}},{"index":{"status":400,"error":{"type":"mapper_parsing_exception","reason":"bad field"}}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"errors":false,"items":[{"index":{"status":200}}]}`))
	}))
	defer server.Close()

	var observed []sink.ElasticsearchItemError
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{
		URL: server.URL, Index: "events", BatchSize: 3,
		OnItemError: func(e sink.ElasticsearchItemError) { observed = append(observed, e) },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two", "three"} {
		err := s.Emit(stream.Record{ID: id, Kind: stream.KindEvent})
		if id == "three" && err == nil {
			t.Fatal("Emit(three) = nil, want batch error")
		}
		if id != "three" && err != nil {
			t.Fatalf("Emit(%s) error = %v", id, err)
		}
	}
	stats := s.Stats()
	if stats.Indexed != 1 || stats.Retriable != 1 || stats.DeadLettered != 1 {
		t.Fatalf("stats after first response = %+v", stats)
	}
	if len(observed) != 2 {
		t.Fatalf("observed item errors = %+v, want 2", observed)
	}
	if observed[0].Record.ID != "two" || !observed[0].Retriable || observed[0].Status != 429 || observed[0].Type != "es_rejected_execution_exception" {
		t.Fatalf("retriable item = %+v", observed[0])
	}
	if observed[1].Record.ID != "three" || !observed[1].DeadLettered || observed[1].Status != 400 || observed[1].Type != "mapper_parsing_exception" {
		t.Fatalf("permanent item = %+v", observed[1])
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush retry error = %v", err)
	}
	if len(retriedIDs) != 1 || retriedIDs[0] != "two" {
		t.Fatalf("retried ids = %v, want only [two]", retriedIDs)
	}
	if got := s.Stats(); got.Indexed != 2 || got.DeadLettered != 1 {
		t.Fatalf("final stats = %+v", got)
	}
}

func TestElasticsearchSinkAbortsOnContextCancellation(t *testing.T) {
	started := make(chan struct{})
	stop := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-stop:
		}
	}))
	defer server.Close()
	defer close(stop)
	ctx, cancel := context.WithCancel(context.Background())
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: server.URL, Index: "events", BatchSize: 1, Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-started
		cancel()
	}()
	if err := s.Emit(stream.Record{ID: "one", Kind: stream.KindEvent}); err == nil {
		t.Fatal("Emit() = nil after context cancellation")
	}
}

func TestElasticsearchSinkEnforcesConfigurableResponseLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errors":false,"padding":"` + strings.Repeat("z", 2048) + `","items":[]}`))
	}))
	defer server.Close()
	s, err := sink.NewElasticsearchSink(sink.ElasticsearchOptions{URL: server.URL, Index: "events", BatchSize: 1, MaxResponseBytes: 512})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(stream.Record{ID: "one", Kind: stream.KindEvent}); err == nil || !strings.Contains(err.Error(), "exceeds configured limit") {
		t.Fatalf("Emit() error = %v, want response-limit error", err)
	}
}
