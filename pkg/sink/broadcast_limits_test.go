package sink

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBroadcastHubClientCapAndLagReason(t *testing.T) {
	h := newBroadcastHubWithOptions(8, 1, 1)
	first, err := h.subscribe("", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.subscribe("", nil); err != errTooManyClients {
		t.Fatalf("second subscribe error = %v, want errTooManyClients", err)
	}
	if got := h.clientCount(); got != 1 {
		t.Fatalf("clientCount = %d, want 1", got)
	}
	if err := h.emit(broadcastRecord("0001", "C", "T")); err != nil {
		t.Fatal(err)
	}
	if err := h.emit(broadcastRecord("0002", "C", "T")); err != nil {
		t.Fatal(err)
	}
	// Queue capacity is 1, so the second emit drops the slow client.
	if !first.Lagged() || first.LagReason() != "lagged" {
		t.Fatalf("client lagged=%v reason=%q, want true/lagged", first.Lagged(), first.LagReason())
	}
	if got := first.LastDeliveredID(); got != "0001" {
		t.Fatalf("LastDeliveredID = %q, want 0001", got)
	}
	m := h.metrics()
	if m.ActiveClients != 0 || m.DroppedClients != 1 || m.LostFrames != 1 {
		t.Fatalf("metrics = %+v, want active=0 drops=1 lost=1", m)
	}
}

func TestSSEClientCapReturns503(t *testing.T) {
	s := NewSSE()
	defer s.Close()
	s.SetMaxClients(1)
	if _, err := s.hub.subscribe("", nil); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/events", nil)
	s.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", w.Code)
	}
	if w.Header().Get("Retry-After") == "" {
		t.Fatal("503 response missing Retry-After header")
	}
}
