package sink

import (
	"fmt"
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

func TestWebSocketTopicSubscriptionMatchesDecodedValues(t *testing.T) {
	contractRaw := xdr.ContractId{0x11, 0x22, 0x33}
	scAddr := xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &contractRaw}
	addrStr, err := scAddr.String()
	if err != nil {
		t.Fatal(err)
	}
	addrVal, err := xdr.NewScVal(xdr.ScValTypeScvAddress, scAddr)
	if err != nil {
		t.Fatal(err)
	}
	addrEncoded, err := xdr.MarshalBase64(addrVal)
	if err != nil {
		t.Fatal(err)
	}

	u32Val, err := xdr.NewScVal(xdr.ScValTypeScvU32, xdr.Uint32(42))
	if err != nil {
		t.Fatal(err)
	}
	u32Encoded, err := xdr.MarshalBase64(u32Val)
	if err != nil {
		t.Fatal(err)
	}

	strVal, err := xdr.NewScVal(xdr.ScValTypeScvString, xdr.ScString("mint"))
	if err != nil {
		t.Fatal(err)
	}
	strEncoded, err := xdr.MarshalBase64(strVal)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		sub     string
		topic   string
		wantHit bool
	}{
		{name: "decoded address", sub: addrStr, topic: addrEncoded, wantHit: true},
		{name: "decoded u32", sub: "42", topic: u32Encoded, wantHit: true},
		{name: "decoded string", sub: "mint", topic: strEncoded, wantHit: true},
		{name: "raw base64", sub: addrEncoded, topic: addrEncoded, wantHit: true},
		{name: "mismatch", sub: "burn", topic: strEncoded, wantHit: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := NewWebSocketServerSink()
			server := httptest.NewServer(s)
			defer server.Close()
			defer s.Close()

			c := dialWS(t, server.URL)
			if err := c.WriteJSON(map[string]any{"action": "subscribe", "topic": tc.sub}); err != nil {
				t.Fatal(err)
			}
			if got := readWS(t, c); got["action"] != "subscribe" {
				t.Fatalf("subscribe ack = %v", got)
			}
			if err := s.Emit(broadcastRecord("1", "CA", tc.topic)); err != nil {
				t.Fatal(err)
			}
			if err := s.Emit(broadcastRecord("2", "CA", addrEncoded)); err != nil {
				t.Fatal(err)
			}
			if tc.wantHit {
				if got := readWS(t, c); got["id"] != "1" {
					t.Fatalf("got id = %v, want 1", got["id"])
				}
			} else {
				// Subscribe to "mint" would not match "1" (mint) if sub is "burn";
				// verify "1" was skipped by checking no message arrives before timeout
				// or emitting a matching record.
				if err := c.WriteJSON(map[string]any{"action": "subscribe", "topic": addrStr}); err != nil {
					t.Fatal(err)
				}
				if got := readWS(t, c); got["action"] != "subscribe" {
					t.Fatalf("second subscribe ack = %v", got)
				}
				if err := s.Emit(broadcastRecord("3", "CA", addrEncoded)); err != nil {
					t.Fatal(err)
				}
				if got := readWS(t, c); got["id"] != "3" {
					t.Fatalf("got id = %v, want 3 (1 should have been filtered)", got["id"])
				}
			}
		})
	}
}

func TestWebSocketResumeFromInBandAndHandshake(t *testing.T) {
	s := NewWebSocketServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()

	for _, rec := range []struct{ id, contract, topic string }{
		{"0001", "CA", "TA"},
		{"0002", "CB", "TA"},
		{"0003", "CA", "TA"},
	} {
		if err := s.Emit(broadcastRecord(rec.id, rec.contract, rec.topic)); err != nil {
			t.Fatal(err)
		}
	}

	// 1. In-band resume with contract filter.
	c := dialWS(t, server.URL)
	if err := c.WriteJSON(map[string]any{"action": "subscribe", "contract": "CA", "resume_from": "0001"}); err != nil {
		t.Fatal(err)
	}
	ack := readWS(t, c)
	if ack["action"] != "subscribe" || ack["resume_from"] != "0001" || ack["replayed"] != float64(1) {
		t.Fatalf("unexpected resume ack: %v", ack)
	}
	if got := readWS(t, c); got["id"] != "0003" {
		t.Fatalf("replayed record = %v, want 0003", got)
	}
	if err := s.Emit(broadcastRecord("0004", "CA", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "0004" {
		t.Fatalf("live record after resume = %v, want 0004", got)
	}

	// 2. Expired/unknown resume_from returns an error without dropping the connection.
	if err := c.WriteJSON(map[string]any{"action": "resume", "resume_from": "9999"}); err != nil {
		t.Fatal(err)
	}
	errReply := readWS(t, c)
	if errReply["error"] == nil || errReply["code"] != "replay_expired" {
		t.Fatalf("expected replay_expired error, got %v", errReply)
	}
	if err := s.Emit(broadcastRecord("0005", "CA", "TA")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["id"] != "0005" {
		t.Fatalf("connection should remain alive after replay_expired, got %v", got)
	}

	// 3. Handshake ?resume_from=0003 replays 0004 and 0005.
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?resume_from=0003"
	c2, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("handshake resume dial: %v", err)
	}
	defer func() { _ = c2.Close() }()
	if got := readWS(t, c2); got["id"] != "0004" {
		t.Fatalf("handshake replayed first = %v, want 0004", got)
	}
	if got := readWS(t, c2); got["id"] != "0005" {
		t.Fatalf("handshake replayed second = %v, want 0005", got)
	}

	// 4. Handshake with expired resume_from returns 409 Conflict.
	expiredURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?resume_from=missing"
	conn, resp, err := websocket.DefaultDialer.Dial(expiredURL, nil)
	if conn != nil {
		_ = conn.Close()
	}
	if resp == nil || resp.StatusCode != http.StatusConflict {
		t.Fatalf("expired handshake status = %v, err = %v, want 409", resp, err)
	}
	_ = resp.Body.Close()
}

func TestWebSocketCompressionNegotiation(t *testing.T) {
	s := NewWebSocketServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()

	dialer := websocket.Dialer{EnableCompression: true}
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	c, resp, err := dialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("compressed dial: %v", err)
	}
	defer func() { _ = c.Close() }()

	if ext := resp.Header.Get("Sec-WebSocket-Extensions"); !strings.Contains(ext, "permessage-deflate") {
		t.Fatalf("Sec-WebSocket-Extensions = %q, want permessage-deflate", ext)
	}
	if err := c.WriteJSON(map[string]any{"action": "list"}); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, c); got["action"] != "list" {
		t.Fatalf("compressed list ack = %v", got)
	}
}

func TestWebSocketReplyBackpressureDoesNotDropConnection(t *testing.T) {
	s := NewWebSocketServerSink()
	server := httptest.NewServer(s)
	defer server.Close()
	defer s.Close()

	c := dialWS(t, server.URL)
	const burst = 32
	for i := range burst {
		if err := c.WriteJSON(map[string]any{"action": "subscribe", "contract": fmt.Sprintf("C%02d", i)}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	for i := range burst {
		got := readWS(t, c)
		if got["action"] != "subscribe" {
			t.Fatalf("reply %d = %v, want subscribe ack", i, got)
		}
	}
}
