package sink

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func dialWS(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(url, "http")+"/events", nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}
func readWS(t *testing.T, c *websocket.Conn) map[string]any {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var m map[string]any
	if err := c.ReadJSON(&m); err != nil {
		t.Fatal(err)
	}
	return m
}
func subscribeWS(t *testing.T, c *websocket.Conn, kind, id string) {
	t.Helper()
	if err := c.WriteJSON(map[string]string{"subscribe": kind, "id": id}); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["subscribed"] != kind || got["id"] != id {
		t.Fatalf("bad acknowledgement %v", got)
	}
}
func TestWebSocketSubscriptionsAndShutdown(t *testing.T) {
	s := NewWebSocket()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	a := dialWS(t, server.URL)
	b := dialWS(t, server.URL)
	subscribeWS(t, a, "contract", "CA")
	subscribeWS(t, a, "topic", "TA")
	subscribeWS(t, b, "contract", "CB")
	for _, r := range []struct{ id, c, topic string }{{"1", "CA", "wrong"}, {"2", "other", "TA"}, {"3", "CB", "TA"}, {"4", "CA", "TA"}} {
		if err := s.Emit(broadcastRecord(r.id, r.c, r.topic)); err != nil {
			t.Fatal(err)
		}
	}
	if got := readWS(t, a); got["id"] != "4" {
		t.Fatalf("wrong filtered record %v", got)
	}
	if got := readWS(t, b); got["id"] != "3" {
		t.Fatalf("wrong contract record %v", got)
	}
	subscribeWS(t, a, "contract", "CB")
	if err := s.Emit(broadcastRecord("5", "CB", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, a); got["id"] != "5" {
		t.Fatal(got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	_ = a.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := a.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("shutdown error %v", err)
	}
	if err := s.Emit(broadcastRecord("6", "C", "T")); err == nil {
		t.Fatal("emit after shutdown")
	}
}
func TestWebSocketAuthRequiresBearerToken(t *testing.T) {
	s := NewWebSocket()
	rejections := 0
	s.SetAuth("s3cret", func() { rejections++ })
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/events"

	for _, auth := range []string{"", "Bearer wrong"} {
		header := http.Header{}
		if auth != "" {
			header.Set("Authorization", auth)
		}
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL, header)
		if conn != nil {
			_ = conn.Close()
		}
		if err == nil {
			t.Fatalf("websocket dial with Authorization %q was accepted", auth)
		}
		if resp == nil || resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("Authorization %q: response = %v, want 401", auth, resp)
		}
		_ = resp.Body.Close()
	}
	if rejections != 2 {
		t.Fatalf("rejections = %d, want 2", rejections)
	}

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer s3cret"}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("websocket dial with valid token: %v", err)
	}
	_ = conn.Close()
}

func TestWebSocketDynamicUnsubscribeAndCleanup(t *testing.T) {
	s := NewWebSocketServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	c := dialWS(t, server.URL)

	write := func(payload map[string]any) map[string]any {
		t.Helper()
		if err := c.WriteJSON(payload); err != nil {
			t.Fatal(err)
		}
		return readWS(t, c)
	}

	if got := write(map[string]any{"action": "subscribe", "contract": "CA", "topic": "TA"}); got["subscribed"] != "all" {
		t.Fatalf("combined subscribe ack = %v", got)
	}
	// A non-matching record is filtered before a matching one, so reading
	// "1" next proves "2" never reached this client.
	if err := s.Emit(broadcastRecord("2", "CA", "TB")); err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(broadcastRecord("1", "CA", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "1" {
		t.Fatalf("combined match = %v", got)
	}

	if got := write(map[string]any{"action": "unsubscribe", "contract": "CA"}); got["action"] != "unsubscribe" {
		t.Fatalf("unsubscribe ack = %v", got)
	}
	if err := s.Emit(broadcastRecord("3", "other", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "3" {
		t.Fatalf("topic-only match = %v", got)
	}

	if got := write(map[string]any{"action": "subscribe", "contracts": []string{"CB"}}); got["subscribed"] != "contract" {
		t.Fatalf("contract list subscribe ack = %v", got)
	}
	if err := s.Emit(broadcastRecord("4", "CB", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "4" {
		t.Fatalf("contract list match = %v", got)
	}

	if got := write(map[string]any{"action": "reset"}); got["action"] != "reset" {
		t.Fatalf("reset ack = %v", got)
	}
	if err := s.Emit(broadcastRecord("5", "anything", "anything")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "5" {
		t.Fatalf("post-reset match = %v", got)
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if s.ConnectionCount() == 0 && s.SubscriberCount() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("connection cleanup: connections=%d subscribers=%d", s.ConnectionCount(), s.SubscriberCount())
}

func TestWebSocketMalformedSubscriptionAndOrigin(t *testing.T) {
	s := NewWebSocket()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/events", http.Header{"Origin": []string{"https://untrusted.example"}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatal("cross-origin request accepted")
	}
	c := dialWS(t, server.URL)
	if err := c.WriteJSON(map[string]string{"subscribe": "unknown", "id": "C"}); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["error"] == nil {
		t.Fatal(got)
	}
	if err := s.Emit(broadcastRecord("1", "C", "T")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "1" {
		t.Fatal(got)
	}
}

func TestWebSocketTopicSubscriptionMatchesDecodedText(t *testing.T) {
	symbol, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol("transfer"))
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := xdr.MarshalBase64(symbol)
	if err != nil {
		t.Fatal(err)
	}
	s := NewWebSocketServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()
	c := dialWS(t, server.URL)
	if err := c.WriteJSON(map[string]any{"action": "subscribe", "topic": "transfer"}); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["action"] != "subscribe" {
		t.Fatalf("subscribe ack = %v", got)
	}
	if err := s.Emit(broadcastRecord("1", "CA", encoded)); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "1" {
		t.Fatalf("decoded topic record = %v", got)
	}
}
