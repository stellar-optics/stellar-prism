package rpc

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
)

func TestGetEventsBatchRejectsRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://other.invalid", http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	c := New(srv.URL, 2*time.Second)
	_, err := c.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{{StartLedger: 1}})
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("expected redirect error, got %v", err)
	}
}

func TestGetEventsBatchResponseTooLarge(t *testing.T) {
	huge := `{"jsonrpc":"2.0","id":1,"result":{"events":[],"latestLedger":1}}` + strings.Repeat(" ", 1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, huge)
	}))
	defer srv.Close()

	c, err := NewWithOptions(srv.URL, 2*time.Second, NewClientOption{MaxResponseBytes: 64})
	if err != nil {
		t.Fatalf("NewWithOptions: %v", err)
	}
	_, err = c.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{{StartLedger: 1}})
	if err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected size error, got %v", err)
	}
}

func TestHeaderTransportDoesNotForwardHeadersCrossOrigin(t *testing.T) {
	var seenAuth string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"events":[],"latestLedger":1}}`)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()

	client, err := NewWithOptions(redirector.URL, 2*time.Second, NewClientOption{Headers: http.Header{"Authorization": []string{"Bearer secret"}}})
	if err != nil {
		t.Fatalf("NewWithOptions: %v", err)
	}
	// default client blocks redirects and returns error, so no forwarded body/header to target
	_, err = client.GetEventsBatch(context.Background(), []protocol.GetEventsRequest{{StartLedger: 1}})
	if err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("expected redirect error, got %v", err)
	}
	if seenAuth != "" {
		t.Fatalf("auth header was forwarded on redirect: %q", seenAuth)
	}
}
