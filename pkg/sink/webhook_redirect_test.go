package sink_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestWebhookDoesNotFollowRedirects(t *testing.T) {
	var hitTarget bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitTarget = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	codes := []int{301, 302, 307, 308}
	for _, code := range codes {
		hitTarget = false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, code)
		}))
		w, err := sink.NewWebhook(sink.WebhookOptions{
			URL:        srv.URL,
			BatchSize:  1,
			MaxRetries: -1,
			Now:        func() time.Time { return time.Unix(1, 0).UTC() },
		})
		if err != nil {
			srv.Close()
			t.Fatalf("NewWebhook: %v", err)
		}
		err = w.Emit(stream.Record{ID: "1", Kind: stream.KindLedger, Close: &stream.LedgerClose{}})
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), "redirect") {
			t.Fatalf("code %d: expected redirect error, got %v", code, err)
		}
		if hitTarget {
			t.Fatalf("code %d: redirect target was called", code)
		}
	}
}
