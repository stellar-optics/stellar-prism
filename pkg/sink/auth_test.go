package sink_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

func TestServeTokenSignAndVerify(t *testing.T) {
	t.Parallel()

	now := time.Unix(1700000000, 0).UTC()
	tok, err := sink.SignServeToken("super-secret", "sse", 5*time.Minute, now)
	if err != nil {
		t.Fatalf("SignServeToken() error = %v", err)
	}
	if !sink.VerifyServeToken("super-secret", tok, "sse", now.Add(time.Minute)) {
		t.Error("VerifyServeToken(sse) = false, want true")
	}
	if sink.VerifyServeToken("super-secret", tok, "ws", now.Add(time.Minute)) {
		t.Error("VerifyServeToken(ws) = true for sse-scoped token, want false")
	}
	if sink.VerifyServeToken("super-secret", tok, "sse", now.Add(6*time.Minute)) {
		t.Error("VerifyServeToken(expired) = true, want false")
	}
	if sink.VerifyServeToken("wrong-secret", tok, "sse", now.Add(time.Minute)) {
		t.Error("VerifyServeToken(wrong secret) = true, want false")
	}
}

func TestSSEBrowserTokenAndOriginAllowlist(t *testing.T) {
	t.Parallel()

	s := sink.NewSseServerSink()
	defer s.Close()
	s.SetAuth("secret-token", nil)
	s.SetAllowedOrigins([]string{"https://app.example.com"})

	srv := httptest.NewServer(s)
	defer srv.Close()

	// Disallowed origin is rejected with 403.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/events", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("Do(disallowed origin) error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("disallowed origin status = %d, want 403", resp.StatusCode)
	}

	// Allowed origin with signed SSE token succeeds and gets CORS headers.
	tok, err := sink.SignServeToken("secret-token", "sse", time.Minute, time.Now())
	if err != nil {
		t.Fatalf("SignServeToken() error = %v", err)
	}
	req2, _ := http.NewRequest(http.MethodGet, srv.URL+"/events?token="+tok, nil)
	req2.Header.Set("Origin", "https://app.example.com")
	resp2, err := srv.Client().Do(req2)
	if err != nil {
		t.Fatalf("Do(allowed origin) error = %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Errorf("allowed origin + token status = %d, want 200", resp2.StatusCode)
	}
	if got := resp2.Header.Get("Access-Control-Allow-Origin"); got != "https://app.example.com" {
		t.Errorf("Access-Control-Allow-Origin = %q, want https://app.example.com", got)
	}
}

func TestWebSocketBrowserAuthAndOriginAllowlist(t *testing.T) {
	t.Parallel()

	s := sink.NewWebSocketServerSink()
	defer s.Close()
	s.SetAuth("ws-secret", nil)
	s.SetAllowedOrigins([]string{"https://app.example.com"})

	srv := httptest.NewServer(s)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	// Disallowed origin is rejected with 403.
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, http.Header{
		"Origin":                 []string{"https://evil.example.com"},
		"Sec-WebSocket-Protocol": []string{"prism-bearer.ws-secret"},
	})
	if err == nil {
		t.Fatal("Dial(disallowed origin) succeeded, want 403")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Errorf("disallowed origin status = %v, want 403", resp)
	}

	// Allowed origin + Sec-WebSocket-Protocol bearer succeeds.
	conn, resp2, err := websocket.DefaultDialer.Dial(wsURL, http.Header{
		"Origin":                 []string{"https://app.example.com"},
		"Sec-WebSocket-Protocol": []string{"prism-bearer.ws-secret"},
	})
	if err != nil {
		t.Fatalf("Dial(Sec-WebSocket-Protocol) error = %v", err)
	}
	_ = conn.Close()
	if got := resp2.Header.Get("Sec-WebSocket-Protocol"); got != "prism-bearer.ws-secret" {
		t.Errorf("echoed Sec-WebSocket-Protocol = %q, want prism-bearer.ws-secret", got)
	}

	// Allowed origin + scoped URL token succeeds.
	tok, err := sink.SignServeToken("ws-secret", "ws", time.Minute, time.Now())
	if err != nil {
		t.Fatalf("SignServeToken() error = %v", err)
	}
	conn2, _, err := websocket.DefaultDialer.Dial(wsURL+"?token="+tok, http.Header{
		"Origin": []string{"https://app.example.com"},
	})
	if err != nil {
		t.Fatalf("Dial(scoped URL token) error = %v", err)
	}
	_ = conn2.Close()
}
