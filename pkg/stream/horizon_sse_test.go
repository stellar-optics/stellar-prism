package stream_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/toid"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestHorizonSSESource(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "id: 12345-1\nevent: message\ndata: {\"id\":\"12345-1\",\"ledger_sequence\":12345,\"transaction_hash\":\"aabbcc\"}\n\n")
	}))
	defer ts.Close()

	src := stream.NewHorizonSSESource(ts.Client(), stream.HorizonSSEQuery{
		HorizonURL:  ts.URL,
		StartLedger: 12345,
		PageLimit:   10,
	})

	if src.Name() != "horizon-sse" {
		t.Fatalf("expected name horizon-sse, got %s", src.Name())
	}

	seq, ok := src.CursorLedger("12345-1")
	if !ok || seq != 12345 {
		t.Fatalf("expected cursor ledger 12345, got %d (ok=%v)", seq, ok)
	}

	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(batch.Records))
	}
	rec := batch.Records[0]
	if rec.Kind != stream.KindTransaction || rec.Transaction.Hash != "aabbcc" {
		t.Fatalf("unexpected record: %+v", rec)
	}

	src.Rewind(100)
}

type fuzzReadCloser struct{ io.Reader }

func (fuzzReadCloser) Close() error { return nil }

func FuzzSSEDecoder(f *testing.F) {
	for _, seed := range []string{
		"id: 12345-1\nevent: message\ndata: {\"id\":\"12345-1\",\"ledger_sequence\":12345,\"transaction_hash\":\"aabbcc\"}\n\n",
		": comment\n\nretry: 10\ndata: multi\nline\ndata: {}\n\n",
		"id: 1\r\ndata: {\"id\":1}\r\n\r\n",
		"data: not-json\n\n",
		"",
		"id: only\n\n",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 64*1024 {
			t.Skip()
		}
		decoder := stream.NewSSEDecoder(fuzzReadCloser{strings.NewReader(raw)})
		for i := 0; i < 1000; i++ {
			event, err := decoder.Read()
			if err != nil {
				return
			}
			if event == nil {
				return
			}
		}
	})
}

func horizonCursor(ledger, tx, op, event uint32) string {
	return fmt.Sprintf("%019d-%010d", toid.New(int32(ledger), int32(tx), int32(op)).ToInt64(), event) //nolint:gosec // test ledgers fit TOIDs
}

func horizonOperationFrame(cursor, operationType, source, txHash string, ledger uint32, successful bool) string {
	return fmt.Sprintf(`{"id":%q,"paging_token":%q,"type":%q,"source_account":%q,"transaction_hash":%q,"ledger":%d,"created_at":"2024-01-01T00:00:00Z","transaction_successful":%t}`,
		cursor, cursor, operationType, source, txHash, ledger, successful)
}

func TestHorizonStreamParsesOperationsAndFilters(t *testing.T) {
	t.Parallel()

	var gotQuery url.Values
	firstCursor := horizonCursor(1001, 1, 0, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query()
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("Accept = %q", r.Header.Get("Accept"))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		frames := []string{
			horizonOperationFrame(firstCursor, "payment", "GA", "hash-1", 1001, true),
			horizonOperationFrame(horizonCursor(1001, 2, 0, 0), "create_account", "GA", "hash-2", 1001, true),
		}
		for _, frame := range frames {
			_, _ = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", firstCursor, frame)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer server.Close()

	src := stream.NewHorizonStreamSource(server.Client(), stream.HorizonStreamQuery{
		HorizonURL:     server.URL,
		Endpoint:       "operations",
		Types:          []string{"payment"},
		PageLimit:      3,
		StartCursor:    "now",
		Follow:         true,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
	})
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != 1 {
		t.Fatalf("Fetch() returned %d records, want 1", len(batch.Records))
	}
	record := batch.Records[0]
	if record.Kind != stream.KindOperation || record.Sequence != 1001 || record.Operation == nil {
		t.Fatalf("record = %+v, want an operation at ledger 1001", record)
	}
	if record.Operation.Type != "payment" || record.Operation.SourceAccount != "GA" || record.Operation.TransactionHash != "hash-1" {
		t.Errorf("operation = %+v", record.Operation)
	}
	if record.Operation.ResultCode != "success" || record.Transaction == nil || !record.Transaction.Successful {
		t.Errorf("success metadata = %+v", record.Operation)
	}
	if record.ID != horizonCursor(1001, 1, 0, 0) {
		t.Errorf("record ID = %q", record.ID)
	}
	if gotQuery.Get("cursor") != "now" || gotQuery.Get("order") != "asc" || gotQuery.Get("limit") != "3" {
		t.Errorf("query = %v", gotQuery)
	}
	if gotQuery.Get("type") != "payment" {
		t.Errorf("type query = %q", gotQuery.Get("type"))
	}
	if ledger, ok := src.CursorLedger(record.ID); !ok || ledger != 1001 {
		t.Errorf("CursorLedger(%q) = %d, %v", record.ID, ledger, ok)
	}
	if ledger, ok := src.CursorLedger(firstCursor); !ok || ledger != 1001 {
		t.Errorf("CursorLedger(%q) = %d, %v", firstCursor, ledger, ok)
	}
	if _, ok := src.CursorLedger("now"); ok {
		t.Error("CursorLedger(now) reported a position")
	}
}

func TestHorizonStreamReconnectsAndPreservesLastEventID(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	attempts := 0
	var lastEventIDs, cursors []string
	cursor1 := horizonCursor(1001, 1, 0, 0)
	cursor2 := horizonCursor(1002, 1, 0, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		n := attempts
		lastEventIDs = append(lastEventIDs, r.Header.Get("Last-Event-ID"))
		cursors = append(cursors, r.URL.Query().Get("cursor"))
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		switch n {
		case 1:
			_, _ = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", cursor1, horizonOperationFrame(cursor1, "payment", "GA", "hash-1", 1001, true))
		case 2:
			_, _ = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", cursor2, horizonOperationFrame(cursor2, "payment", "GA", "hash-2", 1002, true))
		default:
			t.Errorf("unexpected reconnect attempt %d", n)
		}
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer server.Close()

	src := stream.NewHorizonStreamSource(server.Client(), stream.HorizonStreamQuery{
		HorizonURL:     server.URL,
		PageLimit:      5,
		Follow:         true,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
	})
	first, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("first Fetch() error = %v", err)
	}
	if len(first.Records) != 1 || first.Records[0].Sequence != 1001 {
		t.Fatalf("first Fetch() = %+v", first.Records)
	}
	second, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("second Fetch() error = %v", err)
	}
	if len(second.Records) != 1 || second.Records[0].Sequence != 1002 {
		t.Fatalf("second Fetch() = %+v", second.Records)
	}

	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
	if lastEventIDs[0] != "" {
		t.Errorf("first Last-Event-ID = %q, want empty", lastEventIDs[0])
	}
	if lastEventIDs[1] != cursor1 {
		t.Errorf("second Last-Event-ID = %q, want %q", lastEventIDs[1], cursor1)
	}
	if cursors[1] != cursor1 {
		t.Errorf("second cursor = %q, want %q", cursors[1], cursor1)
	}
}

func TestHorizonStreamRetriesAfterEmptyDropWithBackoff(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	attempts := 0
	cursor := horizonCursor(1001, 1, 0, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if n < 2 {
			return
		}
		_, _ = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", cursor, horizonOperationFrame(cursor, "payment", "GA", "hash-1", 1001, true))
	}))
	defer server.Close()

	src := stream.NewHorizonStreamSource(server.Client(), stream.HorizonStreamQuery{
		HorizonURL:     server.URL,
		PageLimit:      1,
		Follow:         true,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     4 * time.Millisecond,
		MaxRetries:     5,
	})
	batch, err := src.Fetch(context.Background(), "")
	if err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	if len(batch.Records) != 1 {
		t.Fatalf("Fetch() returned %d records, want 1", len(batch.Records))
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}

func TestHorizonStreamGivesUpAfterMaxRetries(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		mu.Unlock()
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	src := stream.NewHorizonStreamSource(server.Client(), stream.HorizonStreamQuery{
		HorizonURL:     server.URL,
		PageLimit:      1,
		InitialBackoff: 2 * time.Millisecond,
		MaxBackoff:     4 * time.Millisecond,
		MaxRetries:     2,
	})
	start := time.Now()
	_, err := src.Fetch(context.Background(), "")
	if err == nil {
		t.Fatal("Fetch() error = nil, want a reconnect failure")
	}
	if elapsed := time.Since(start); elapsed < 5*time.Millisecond {
		t.Errorf("Fetch() gave up after %s, want at least two backoff waits", elapsed)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestHorizonStreamRewindAndStartLedgerCursor(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var cursors []string
	cursor := horizonCursor(100, 1, 0, 0)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		cursors = append(cursors, r.URL.Query().Get("cursor"))
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "id: %s\ndata: %s\n\n", cursor, horizonOperationFrame(cursor, "payment", "GA", "hash", 100, true))
	}))
	defer server.Close()

	src := stream.NewHorizonStreamSource(server.Client(), stream.HorizonStreamQuery{
		HorizonURL:     server.URL,
		PageLimit:      1,
		Follow:         true,
		StartLedger:    100,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     2 * time.Millisecond,
	})
	if _, err := src.Fetch(context.Background(), ""); err != nil {
		t.Fatalf("Fetch() error = %v", err)
	}
	src.Rewind(200)
	if _, err := src.Fetch(context.Background(), ""); err != nil {
		t.Fatalf("Fetch() after Rewind() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(cursors) != 2 {
		t.Fatalf("cursors = %v", cursors)
	}
	if cursors[0] != strconv.FormatInt(toid.New(100, 0, 0).ToInt64(), 10) {
		t.Errorf("start cursor = %q, want ledger 100", cursors[0])
	}
	if cursors[1] != strconv.FormatInt(toid.New(200, 0, 0).ToInt64(), 10) {
		t.Errorf("rewind cursor = %q, want ledger 200", cursors[1])
	}
}

type eofSSEReader struct {
	data []byte
	done bool
}

func (r *eofSSEReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	return copy(p, r.data), io.EOF
}

func (r *eofSSEReader) Close() error { return nil }

func TestSSEDecoderReadsAllBufferedEventsAtEOF(t *testing.T) {
	t.Parallel()
	decoder := stream.NewSSEDecoder(&eofSSEReader{data: []byte("id: 1\ndata: one\n\nid: 2\ndata: two\n\n")})
	for _, want := range []string{"1", "2"} {
		event, err := decoder.Read()
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
		if event.ID != want {
			t.Fatalf("event ID = %q, want %q", event.ID, want)
		}
	}
	if _, err := decoder.Read(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Read() error = %v, want EOF", err)
	}
}
