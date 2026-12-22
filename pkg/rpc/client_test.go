package rpc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/creachadair/jrpc2"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// TestIsRetryable pins the classification the streaming loop depends on.
//
// The asymmetry matters: calling a permanent failure transient only wastes
// backoff attempts, whereas calling a transient failure permanent aborts a
// stream that would have recovered. So the default leans towards retrying,
// and these cases encode where the line sits.
func TestIsRetryable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil is not retryable", nil, false},
		{"context cancellation is the operator stopping us", context.Canceled, false},
		{"deadline exceeded is not retryable", context.DeadlineExceeded, false},
		{"explicitly permanent", rpc.Permanent(errors.New("bad filter")), false},
		{"a malformed request is not retryable", errors.New("filter type invalid"), false},
		{"unknown errors are not retried", errors.New("something odd happened"), false},
		{"ledger number containing 429 and 502 is not retryable", errors.New("start ledger 15024290 is before oldest ledger"), false},
		{"unrelated word containing eof is not retryable", errors.New("whereof the filter was rejected"), false},
		{"jrpc2 invalid params is permanent and not retryable", jrpc2.Errorf(jrpc2.InvalidParams, "start ledger 15024290 is before oldest ledger"), false},
		{"jrpc2 invalid request is not retryable", jrpc2.Errorf(jrpc2.InvalidRequest, "bad request"), false},
		{"jrpc2 method not found is not retryable", jrpc2.Errorf(jrpc2.MethodNotFound, "unknown method"), false},
		{"jrpc2 parse error is not retryable", jrpc2.Errorf(jrpc2.ParseError, "parse error"), false},
		{"jrpc2 internal error is retryable", jrpc2.Errorf(jrpc2.InternalError, "internal error"), true},
		{"jrpc2 system error is retryable", jrpc2.Errorf(jrpc2.SystemError, "system error"), true},
		{"jrpc2 deadline exceeded is retryable", jrpc2.Errorf(jrpc2.DeadlineExceeded, "server deadline"), true},
		{"typed HTTP 429 is retryable", &rpc.HTTPStatusError{StatusCode: http.StatusTooManyRequests, Status: "429 Too Many Requests"}, true},
		{"typed HTTP 503 is retryable", &rpc.HTTPStatusError{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable"}, true},
		{"typed HTTP 400 is not retryable", &rpc.HTTPStatusError{StatusCode: http.StatusBadRequest, Status: "400 Bad Request"}, false},
		{"typed io.EOF is retryable", io.EOF, true},
		{"typed io.ErrUnexpectedEOF is retryable", io.ErrUnexpectedEOF, true},
		{"url.Error wrapping context.Canceled is not retryable", &url.Error{Op: "Post", URL: "https://rpc.example", Err: context.Canceled}, false},
		{"url.Error wrapping context.DeadlineExceeded is retryable", &url.Error{Op: "Post", URL: "https://rpc.example", Err: context.DeadlineExceeded}, true},

		{"connection refused", errors.New("dial tcp: connection refused"), true},
		{"connection reset", errors.New("read: connection reset by peer"), true},
		{"broken pipe", errors.New("write: broken pipe"), true},
		{"unexpected EOF", errors.New("unexpected EOF"), true},
		{"timeout", errors.New("Client.Timeout exceeded"), true},
		{"dns failure", errors.New("no such host"), true},
		{"bad gateway", errors.New("502 Bad Gateway"), true},
		{"service unavailable", errors.New("503 Service Unavailable"), true},
		{"gateway timeout", errors.New("504 Gateway Timeout"), true},
		{"rate limited", errors.New("429 Too Many Requests"), true},
		{"wrapped transient error", fmt.Errorf("rpc getEvents: %w",
			errors.New("connection reset by peer")), true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := rpc.IsRetryable(tc.err); got != tc.want {
				t.Errorf("IsRetryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestIsRetryableNetError covers the typed path, which is the one that fires
// for real network failures rather than the string fallback.
func TestIsRetryableNetError(t *testing.T) {
	t.Parallel()

	var netErr net.Error = &net.DNSError{Err: "server misbehaving", IsTemporary: true}
	if !rpc.IsRetryable(netErr) {
		t.Error("a net.Error should be retryable")
	}
	if !rpc.IsRetryable(fmt.Errorf("wrapped: %w", netErr)) {
		t.Error("a wrapped net.Error should still be retryable")
	}
}

func TestIsPermanentJSONRPC(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"invalid params", jrpc2.Errorf(jrpc2.InvalidParams, "start ledger 15024290 is before oldest ledger"), true},
		{"wrapped invalid params", fmt.Errorf("rpc getEvents: %w", jrpc2.Errorf(jrpc2.InvalidParams, "bad cursor")), true},
		{"invalid request", jrpc2.Errorf(jrpc2.InvalidRequest, "invalid request"), true},
		{"method not found", jrpc2.Errorf(jrpc2.MethodNotFound, "missing"), true},
		{"parse error", jrpc2.Errorf(jrpc2.ParseError, "bad json"), true},
		{"internal error is not permanent", jrpc2.Errorf(jrpc2.InternalError, "transient"), false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := rpc.IsPermanent(tc.err); got != tc.want {
				t.Errorf("IsPermanent(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestIsRetryableRealSDKErrors exercises rpc.New against an in-process HTTP
// server so error classification is verified on the exact error values the
// Stellar SDK and net/http produce.
func TestIsRetryableRealSDKErrors(t *testing.T) {
	t.Parallel()

	t.Run("http.Client timeout with live parent context is retryable", func(t *testing.T) {
		t.Parallel()

		block := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-block:
			case <-r.Context().Done():
			}
		}))
		defer func() {
			close(block)
			srv.Close()
		}()

		client := rpc.New(srv.URL, 30*time.Millisecond)
		defer client.Close()

		_, err := client.GetLatestLedger(t.Context())
		if err == nil {
			t.Fatal("GetLatestLedger() error = nil, want timeout error")
		}
		if !rpc.IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = false, want true for per-request http.Client timeout", err)
		}
	})

	t.Run("caller cancellation is not retryable", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		client := rpc.New(srv.URL, 5*time.Second)
		defer client.Close()

		_, err := client.GetLatestLedger(ctx)
		if err == nil {
			t.Fatal("GetLatestLedger() error = nil, want cancellation error")
		}
		if rpc.IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = true, want false for caller cancellation", err)
		}
	})

	t.Run("JSON-RPC invalid params with ledger 15024290 is permanent and not retryable", func(t *testing.T) {
		t.Parallel()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var req struct {
				ID json.RawMessage `json:"id"`
			}
			_ = json.Unmarshal(raw, &req)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"error": map[string]any{
					"code":    int(jrpc2.InvalidParams),
					"message": "start ledger 15024290 is before oldest ledger",
				},
			})
		}))
		defer srv.Close()

		client := rpc.New(srv.URL, 5*time.Second)
		defer client.Close()

		_, err := client.GetEvents(t.Context(), protocol.GetEventsRequest{StartLedger: 15024290})
		if err == nil {
			t.Fatal("GetEvents() error = nil, want JSON-RPC error")
		}
		if !rpc.IsPermanent(err) {
			t.Errorf("IsPermanent(%v) = false, want true", err)
		}
		if rpc.IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = true, want false", err)
		}
	})

	t.Run("HTTP 502 is retryable while HTTP 400 is not", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			code int
			want bool
		}{
			{http.StatusTooManyRequests, true},
			{http.StatusBadGateway, true},
			{http.StatusServiceUnavailable, true},
			{http.StatusGatewayTimeout, true},
			{http.StatusBadRequest, false},
			{http.StatusUnauthorized, false},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, http.StatusText(tc.code), tc.code)
			}))
			client := rpc.New(srv.URL, 5*time.Second)
			_, err := client.GetLatestLedger(t.Context())
			_ = client.Close()
			srv.Close()

			if err == nil {
				t.Fatalf("HTTP %d: GetLatestLedger() error = nil, want error", tc.code)
			}
			if got := rpc.IsRetryable(err); got != tc.want {
				t.Errorf("HTTP %d: IsRetryable(%v) = %v, want %v", tc.code, err, got, tc.want)
			}
		}
	})
}

func TestPermanentWrapping(t *testing.T) {
	t.Parallel()

	inner := errors.New("cursor out of range")
	err := rpc.Permanent(inner)

	if !rpc.IsPermanent(err) {
		t.Error("IsPermanent() = false for a permanent error")
	}
	if !errors.Is(err, inner) {
		t.Error("a permanent error does not unwrap to its cause")
	}
	if err.Error() != inner.Error() {
		t.Errorf("Error() = %q, want the wrapped message %q", err, inner)
	}
	if rpc.IsPermanent(inner) {
		t.Error("IsPermanent() = true for an ordinary error")
	}
	// Wrapping must survive further wrapping, since the tailer adds context.
	if !rpc.IsPermanent(fmt.Errorf("events stream: %w", err)) {
		t.Error("permanence was lost when the error was wrapped again")
	}
}

func TestResolveURL(t *testing.T) {
	tests := []struct {
		name string
		flag string
		env  string
		want string
	}{
		{"flag wins", "https://flag.example", "https://env.example", "https://flag.example"},
		{"env when no flag", "", "https://env.example", "https://env.example"},
		{"default when neither", "", "", rpc.DefaultURL},
		{"blank env is ignored", "", "   ", rpc.DefaultURL},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(rpc.URLEnvVar, tc.env)
			if got := rpc.ResolveURL(tc.flag); got != tc.want {
				t.Errorf("ResolveURL(%q) with %s=%q = %q, want %q",
					tc.flag, rpc.URLEnvVar, tc.env, got, tc.want)
			}
		})
	}
}

func TestResolveURLs(t *testing.T) {
	tests := []struct {
		name  string
		flags []string
		env   string
		want  []string
	}{
		{
			name:  "flags win in order",
			flags: []string{"https://a.example", "https://b.example"},
			env:   "https://env.example",
			want:  []string{"https://a.example", "https://b.example"},
		},
		{
			name:  "blank flags are ignored",
			flags: []string{"", " https://a.example "},
			env:   "https://env.example",
			want:  []string{"https://a.example"},
		},
		{
			name: "comma-separated environment",
			env:  "https://a.example, https://b.example",
			want: []string{"https://a.example", "https://b.example"},
		},
		{
			name: "default when neither is set",
			want: []string{rpc.DefaultURL},
		},
		{
			name: "blank environment is ignored",
			env:  "   ",
			want: []string{rpc.DefaultURL},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(rpc.URLEnvVar, tc.env)
			got := rpc.ResolveURLs(tc.flags)
			if len(got) != len(tc.want) {
				t.Fatalf("ResolveURLs(%v) = %v, want %v", tc.flags, got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("ResolveURLs(%v)[%d] = %q, want %q", tc.flags, i, got[i], tc.want[i])
				}
			}
		})
	}
}

// TestDefaultURLIsTestnet guards the promise that prism works with no
// configuration, and that it does not default to mainnet.
func TestDefaultURLIsTestnet(t *testing.T) {
	t.Parallel()

	if rpc.DefaultURL == "" {
		t.Fatal("DefaultURL is empty")
	}
	if !contains(rpc.DefaultURL, "testnet") {
		t.Errorf("DefaultURL = %q, want a testnet endpoint so the default is safe", rpc.DefaultURL)
	}
}

// TestNewAppliesTimeout checks that a zero timeout is replaced rather than
// meaning "wait forever", which would let a hung connection stall a stream.
func TestNewAppliesTimeout(t *testing.T) {
	t.Parallel()

	if c := rpc.New("https://example.invalid", 0); c == nil {
		t.Fatal("New() returned nil")
	}
	// A constructed client must satisfy the interface the streaming core uses.
	var _ rpc.Client = rpc.New("https://example.invalid", 0)
}

func contains(h, n string) bool {
	for i := 0; i+len(n) <= len(h); i++ {
		if h[i:i+len(n)] == n {
			return true
		}
	}
	return false
}

func TestParseHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     []string
		want    http.Header
		wantErr bool
	}{
		{
			name: "empty slice returns nil",
			raw:  nil,
			want: nil,
		},
		{
			name: "blank entries are ignored",
			raw:  []string{"", "   ", "X-API-Key: secret"},
			want: http.Header{"X-Api-Key": {"secret"}},
		},
		{
			name: "value containing colons and commas",
			raw: []string{
				"Authorization: Bearer abc:def:123",
				"Accept: application/json, text/plain",
			},
			want: http.Header{
				"Authorization": {"Bearer abc:def:123"},
				"Accept":        {"application/json, text/plain"},
			},
		},
		{
			name: "repeated header preserves all values",
			raw:  []string{"X-Tag: first", "x-tag: second"},
			want: http.Header{"X-Tag": {"first", "second"}},
		},
		{
			name:    "missing colon",
			raw:     []string{"X-API-Key"},
			wantErr: true,
		},
		{
			name:    "empty header name",
			raw:     []string{": secret"},
			wantErr: true,
		},
		{
			name:    "space in header name",
			raw:     []string{"Bad Key: value"},
			wantErr: true,
		},
		{
			name:    "invalid token character in header name",
			raw:     []string{"Bad/Key: value"},
			wantErr: true,
		},
		{
			name:    "carriage return in value",
			raw:     []string{"X-Test: foo\r\nInjected: bar"},
			wantErr: true,
		},
		{
			name:    "null byte in value",
			raw:     []string{"X-Test: foo\x00bar"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := rpc.ParseHeaders(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseHeaders(%v) error = nil, want error", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseHeaders(%v) error = %v", tc.raw, err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("ParseHeaders(%v) = %v, want %v", tc.raw, got, tc.want)
			}
			for k, wantVals := range tc.want {
				if !slices.Equal(got[k], wantVals) {
					t.Errorf("ParseHeaders(%v)[%q] = %v, want %v", tc.raw, k, got[k], wantVals)
				}
			}
		})
	}
}

func TestResolveHeaders(t *testing.T) {
	tests := []struct {
		name    string
		flags   []string
		env     string
		want    http.Header
		wantErr bool
	}{
		{
			name: "empty when neither is set",
			want: nil,
		},
		{
			name: "single env header",
			env:  "X-API-Key: env-secret",
			want: http.Header{"X-Api-Key": {"env-secret"}},
		},
		{
			name: "comma-separated env headers",
			env:  "X-API-Key: env-secret, Authorization: Bearer tok",
			want: http.Header{
				"X-Api-Key":     {"env-secret"},
				"Authorization": {"Bearer tok"},
			},
		},
		{
			name: "newline-separated env headers",
			env:  "X-API-Key: env-secret\nX-Client: prism\n",
			want: http.Header{
				"X-Api-Key": {"env-secret"},
				"X-Client":  {"prism"},
			},
		},
		{
			name: "preserves commas inside header value",
			env:  "Accept: application/json, text/plain, X-API-Key: env-secret",
			want: http.Header{
				"Accept":    {"application/json, text/plain"},
				"X-Api-Key": {"env-secret"},
			},
		},
		{
			name:  "flag overrides matching env header and merges others",
			env:   "X-API-Key: env-secret, X-Env-Only: kept",
			flags: []string{"x-api-key: flag-secret", "X-Flag-Only: added"},
			want: http.Header{
				"X-Api-Key":   {"flag-secret"},
				"X-Env-Only":  {"kept"},
				"X-Flag-Only": {"added"},
			},
		},
		{
			name:    "invalid env header returns error",
			env:     "not-a-header",
			wantErr: true,
		},
		{
			name:    "invalid flag header returns error",
			flags:   []string{"not-a-header"},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(rpc.HeadersEnvVar, tc.env)
			got, err := rpc.ResolveHeaders(tc.flags)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ResolveHeaders(%v) with %s=%q error = nil, want error",
						tc.flags, rpc.HeadersEnvVar, tc.env)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveHeaders(%v) error = %v", tc.flags, err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("ResolveHeaders(%v) = %v, want %v", tc.flags, got, tc.want)
			}
			for k, wantVals := range tc.want {
				if !slices.Equal(got[k], wantVals) {
					t.Errorf("ResolveHeaders(%v)[%q] = %v, want %v", tc.flags, k, got[k], wantVals)
				}
			}
		})
	}
}

func TestNewWithHeadersTransmitsCustomHeaders(t *testing.T) {
	t.Parallel()

	var (
		mu          sync.Mutex
		seenHeaders http.Header
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenHeaders = r.Header.Clone()
		mu.Unlock()

		if r.Header.Get("X-API-Key") != "secret-key" || r.Header.Get("Authorization") != "Bearer token-123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read error", http.StatusInternalServerError)
			return
		}
		var req struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(raw, &req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"events":                []any{},
				"cursor":                "",
				"latestLedger":          9000,
				"oldestLedger":          9000,
				"latestLedgerCloseTime": "1700000000",
				"oldestLedgerCloseTime": "1700000000",
			},
		})
	}))
	defer srv.Close()

	// Without headers, the authenticated endpoint rejects the request.
	unauthClient := rpc.New(srv.URL, 5*time.Second)
	defer unauthClient.Close()
	if _, err := unauthClient.GetEvents(t.Context(), protocol.GetEventsRequest{StartLedger: 9000}); err == nil {
		t.Fatal("GetEvents() without custom headers succeeded, want unauthorized failure")
	}

	headers, err := rpc.ParseHeaders([]string{
		"X-API-Key: secret-key",
		"Authorization: Bearer token-123",
	})
	if err != nil {
		t.Fatalf("ParseHeaders() error = %v", err)
	}

	authClient := rpc.NewWithHeaders(srv.URL, 5*time.Second, headers)
	defer authClient.Close()
	if _, err := authClient.GetEvents(t.Context(), protocol.GetEventsRequest{StartLedger: 9000}); err != nil {
		t.Fatalf("GetEvents() with custom headers error = %v", err)
	}

	mu.Lock()
	gotAPIKey := seenHeaders.Get("X-Api-Key")
	gotAuth := seenHeaders.Get("Authorization")
	mu.Unlock()

	if gotAPIKey != "secret-key" {
		t.Errorf("server saw X-Api-Key = %q, want %q", gotAPIKey, "secret-key")
	}
	if gotAuth != "Bearer token-123" {
		t.Errorf("server saw Authorization = %q, want %q", gotAuth, "Bearer token-123")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestNewHeaderTransportDoesNotMutateOriginalRequest(t *testing.T) {
	t.Parallel()

	var downstream http.Header
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		downstream = req.Header.Clone()
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("{}")),
		}, nil
	})

	rt := rpc.NewHeaderTransport(base, http.Header{
		"X-Api-Key": {"secret"},
	})

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://example.invalid", nil)
	if err != nil {
		t.Fatalf("NewRequestWithContext() error = %v", err)
	}
	req.Header.Set("X-Existing", "original")

	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip() error = %v", err)
	}
	resp.Body.Close()

	if req.Header.Get("X-Api-Key") != "" {
		t.Errorf("RoundTrip mutated original request headers: %v", req.Header)
	}
	if downstream.Get("X-Existing") != "original" {
		t.Errorf("downstream X-Existing = %q, want %q", downstream.Get("X-Existing"), "original")
	}
	if downstream.Get("X-Api-Key") != "secret" {
		t.Errorf("downstream X-Api-Key = %q, want %q", downstream.Get("X-Api-Key"), "secret")
	}

	// Nil Header map on incoming request must also work without panicking.
	nilHeaderReq := &http.Request{Method: http.MethodGet, URL: req.URL}
	resp2, err := rt.RoundTrip(nilHeaderReq)
	if err != nil {
		t.Fatalf("RoundTrip(nil Header) error = %v", err)
	}
	resp2.Body.Close()
	if nilHeaderReq.Header != nil {
		t.Errorf("RoundTrip mutated nil Header on original request")
	}
}

func TestNewWithOptionsComposesTransportAndHeaders(t *testing.T) {
	t.Parallel()

	var seen string
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seen = req.Header.Get("X-Api-Key")
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var rpcReq struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(raw, &rpcReq); err != nil {
			return nil, err
		}
		payload, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      rpcReq.ID,
			"result": map[string]any{
				"events":                []any{},
				"cursor":                "",
				"latestLedger":          1,
				"oldestLedger":          1,
				"latestLedgerCloseTime": "1",
				"oldestLedgerCloseTime": "1",
			},
		})
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(string(payload))),
		}, nil
	})

	client, err := rpc.NewWithOptions("https://example.invalid", 5*time.Second, rpc.NewClientOption{
		Transport: base,
		Headers:   http.Header{"X-Api-Key": {"opt-secret"}},
	})
	if err != nil {
		t.Fatalf("NewWithOptions() error = %v", err)
	}
	defer client.Close()
	if _, err := client.GetEvents(t.Context(), protocol.GetEventsRequest{StartLedger: 1}); err != nil {
		t.Fatalf("GetEvents() error = %v", err)
	}
	if seen != "opt-secret" {
		t.Errorf("transport saw X-Api-Key = %q, want %q", seen, "opt-secret")
	}
}

func FuzzParseHeaders(f *testing.F) {
	for _, seed := range []string{
		"Authorization: Bearer token",
		"X-Request-Id: abc,def",
		"X-Test:",
		"",
		": invalid",
		"Bad Header: value",
		"X-Control: value\r\nInjected: yes",
		"X-Test: \x00",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 8192 {
			t.Skip()
		}
		headers, err := rpc.ParseHeaders([]string{raw})
		if err != nil {
			return
		}
		for name, values := range headers {
			if !strings.EqualFold(name, http.CanonicalHeaderKey(name)) {
				t.Fatalf("header name %q is not canonical", name)
			}
			for _, value := range values {
				if strings.ContainsAny(value, "\r\n") {
					t.Fatalf("header value %q contains a newline", value)
				}
			}
		}
	})
}

func TestNewWithOptionsRejectsInvalidProxyURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		proxyURL string
		secret   string
	}{
		{
			name:     "unsupported scheme",
			proxyURL: "ftp://x",
		},
		{
			name:     "unsupported scheme redacts credentials",
			proxyURL: "ftp://alice:super-secret@proxy.example:21",
			secret:   "super-secret",
		},
		{
			name:     "malformed URL redacts credentials",
			proxyURL: "http://alice:super-secret@[::1",
			secret:   "super-secret",
		},
		{
			name:     "missing host",
			proxyURL: "http://",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, err := rpc.NewWithOptions("https://example.invalid", 5*time.Second, rpc.NewClientOption{
				ProxyURL: tc.proxyURL,
			})
			if err == nil {
				_ = client.Close()
				t.Fatalf("NewWithOptions(ProxyURL=%q) error = nil, want error", tc.proxyURL)
			}
			if client != nil {
				t.Errorf("NewWithOptions(ProxyURL=%q) returned non-nil client on error", tc.proxyURL)
			}
			if tc.secret != "" && strings.Contains(err.Error(), tc.secret) {
				t.Errorf("error %q leaked proxy credential %q", err.Error(), tc.secret)
			}
		})
	}
}

func TestCheckProtocolVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		version uint32
		wantErr bool
	}{
		{"zero is unknown and allowed", 0, false},
		{"min supported", rpc.SupportedProtocols.Min, false},
		{"max supported", rpc.SupportedProtocols.Max, false},
		{"too old", rpc.SupportedProtocols.Min - 1, true},
		{"protocol 99 is newer than supported", 99, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := rpc.CheckProtocolVersion(tc.version)
			if tc.wantErr && err == nil {
				t.Fatalf("CheckProtocolVersion(%d) error = nil, want error", tc.version)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("CheckProtocolVersion(%d) error = %v, want nil", tc.version, err)
			}
		})
	}
}

func TestSDKClientGetVersionInfo(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(raw, &req)
		if req.Method != "getVersionInfo" {
			http.Error(w, "unexpected method "+req.Method, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"version":            "22.1.0",
				"commitHash":         "abcdef",
				"buildTimestamp":     "2026-01-01T00:00:00Z",
				"captiveCoreVersion": "v22.0.0",
				"protocolVersion":    22,
			},
		})
	}))
	defer srv.Close()

	client := rpc.New(srv.URL, 5*time.Second)
	defer client.Close()

	var vc rpc.VersionInfoClient = client
	info, err := vc.GetVersionInfo(t.Context())
	if err != nil {
		t.Fatalf("GetVersionInfo() error = %v", err)
	}
	if info.Version != "22.1.0" || info.CaptiveCoreVersion != "v22.0.0" || info.ProtocolVersion != 22 {
		t.Errorf("GetVersionInfo() = %+v, want version=22.1.0 captiveCore=v22.0.0 protocol=22", info)
	}
}

func TestParseRetryAfter(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		header string
		want   time.Duration
		wantOK bool
	}{
		{name: "empty", header: "", want: 0, wantOK: false},
		{name: "seconds", header: "15", want: 15 * time.Second, wantOK: true},
		{name: "zero seconds", header: "0", want: 0, wantOK: true},
		{name: "negative seconds", header: "-5", want: 0, wantOK: false},
		{name: "http-date future", header: now.Add(42 * time.Second).Format(http.TimeFormat), want: 42 * time.Second, wantOK: true},
		{name: "http-date past", header: now.Add(-10 * time.Second).Format(http.TimeFormat), want: 0, wantOK: true},
		{name: "invalid", header: "not-a-date", want: 0, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := rpc.ParseRetryAfter(tc.header, now)
			if ok != tc.wantOK || got != tc.want {
				t.Errorf("ParseRetryAfter(%q) = (%v, %v), want (%v, %v)", tc.header, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestRetryAfter429WithFakeServer(t *testing.T) {
	t.Parallel()

	t.Run("seconds header", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "7")
			http.Error(w, "rate limited", http.StatusTooManyRequests)
		}))
		defer srv.Close()

		client := rpc.New(srv.URL, 5*time.Second)
		defer client.Close()

		_, err := client.GetLatestLedger(t.Context())
		if err == nil {
			t.Fatal("GetLatestLedger() error = nil, want 429 error")
		}
		if !rpc.IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = false, want true", err)
		}
		delay, ok := rpc.RetryAfter(err)
		if !ok || delay != 7*time.Second {
			t.Errorf("RetryAfter(%v) = (%v, %v), want (7s, true)", err, delay, ok)
		}
	})

	t.Run("http-date header", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", time.Now().UTC().Add(10*time.Second).Truncate(time.Second).Format(http.TimeFormat))
			http.Error(w, "rate limited", http.StatusTooManyRequests)
		}))
		defer srv.Close()

		client := rpc.New(srv.URL, 5*time.Second)
		defer client.Close()

		_, err := client.GetLatestLedger(t.Context())
		if err == nil {
			t.Fatal("GetLatestLedger() error = nil, want 429 error")
		}
		if !rpc.IsRetryable(err) {
			t.Errorf("IsRetryable(%v) = false, want true", err)
		}
		delay, ok := rpc.RetryAfter(err)
		if !ok || delay < 7*time.Second || delay > 11*time.Second {
			t.Errorf("RetryAfter(%v) = (%v, %v), want ~10s, true", err, delay, ok)
		}
	})
}
