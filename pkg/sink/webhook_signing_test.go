package sink_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

func TestSignWebhookKnownVector(t *testing.T) {
	t.Parallel()
	const (
		secret    = "secret"
		timestamp = "1700000000"
		body      = `{"hello":"world"}`
		want      = "sha256=654f06c856baf080af3fa272934823257a542d35cf1f88099338f850a60601a4"
	)
	got := sink.SignWebhook([]byte(secret), timestamp, []byte(body))
	if got != want {
		t.Fatalf("SignWebhook() = %q, want %q", got, want)
	}
	if !sink.VerifyWebhookSignature([]byte(secret), timestamp, []byte(body), want) {
		t.Fatal("VerifyWebhookSignature() rejected the known vector")
	}

	// Independent reproduction using the documented canonical format:
	// HMAC-SHA256(secret, "<timestamp>.<raw body>").
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "." + body))
	independent := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if got != independent {
		t.Errorf("SignWebhook() = %q, independent HMAC = %q", got, independent)
	}
}

func TestSignWebhookDifferentPayloadsAndSecrets(t *testing.T) {
	t.Parallel()
	secret := []byte("s3cret")
	ts := "1700000123"
	bodyA := []byte(`{"records":[]}`)
	bodyB := []byte(`{"records":[{"id":"1"}]}`)
	sigA := sink.SignWebhook(secret, ts, bodyA)
	sigB := sink.SignWebhook(secret, ts, bodyB)
	if sigA == sigB {
		t.Fatal("different payloads produced the same signature")
	}
	if !strings.HasPrefix(sigA, "sha256=") || len(sigA) != len("sha256=")+64 {
		t.Errorf("signature %q does not have format sha256=<64 hex chars>", sigA)
	}
	if !sink.VerifyWebhookSignature(secret, ts, bodyA, sigA) {
		t.Error("valid signature failed verification")
	}
	if sink.VerifyWebhookSignature(secret, ts, bodyB, sigA) {
		t.Error("signature verified for a different payload")
	}
	if sink.VerifyWebhookSignature([]byte("wrong-secret"), ts, bodyA, sigA) {
		t.Error("signature verified with the wrong secret")
	}
	if sink.VerifyWebhookSignature(secret, "1700000124", bodyA, sigA) {
		t.Error("signature verified with a different timestamp")
	}
}

func TestVerifyWebhookSignatureHandlesMissingAndInvalidInputs(t *testing.T) {
	t.Parallel()
	secret := []byte("secret")
	body := []byte(`{"hello":"world"}`)
	ts := "1700000000"
	valid := sink.SignWebhook(secret, ts, body)

	tests := []struct {
		name      string
		secret    []byte
		timestamp string
		signature string
	}{
		{name: "missing secret", secret: nil, timestamp: ts, signature: valid},
		{name: "empty secret", secret: []byte{}, timestamp: ts, signature: valid},
		{name: "missing timestamp", secret: secret, timestamp: "", signature: valid},
		{name: "missing signature", secret: secret, timestamp: ts, signature: ""},
		{name: "missing prefix", secret: secret, timestamp: ts, signature: strings.TrimPrefix(valid, "sha256=")},
		{name: "wrong prefix", secret: secret, timestamp: ts, signature: "sha1=" + strings.TrimPrefix(valid, "sha256=")},
		{name: "truncated digest", secret: secret, timestamp: ts, signature: "sha256=abcd"},
		{name: "non-hex digest", secret: secret, timestamp: ts, signature: "sha256=" + strings.Repeat("zz", 32)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if sink.VerifyWebhookSignature(tc.secret, tc.timestamp, body, tc.signature) {
				t.Fatal("VerifyWebhookSignature() = true, want false")
			}
		})
	}
}

func TestVerifyWebhookRequestHeaders(t *testing.T) {
	t.Parallel()
	secret := []byte("secret")
	body := []byte(`{"hello":"world"}`)
	ts := "1700000000"
	req, err := http.NewRequest(http.MethodPost, "https://example.com/hook", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(sink.HeaderWebhookTimestamp, ts)
	req.Header.Set(sink.HeaderWebhookSignature, sink.SignWebhook(secret, ts, body))
	if !sink.VerifyWebhookRequest(req, secret, body) {
		t.Fatal("VerifyWebhookRequest() rejected a valid signed request")
	}
	if sink.VerifyWebhookRequest(req, secret, []byte(`{"hello":"tampered"}`)) {
		t.Error("VerifyWebhookRequest() accepted a tampered body")
	}
	if sink.VerifyWebhookRequest(nil, secret, body) {
		t.Error("VerifyWebhookRequest(nil) = true, want false")
	}
	unsigned, _ := http.NewRequest(http.MethodPost, "https://example.com/hook", nil)
	if sink.VerifyWebhookRequest(unsigned, secret, body) {
		t.Error("VerifyWebhookRequest() accepted missing headers")
	}
}

func TestWebhookMissingSecretLegacyUnsigned(t *testing.T) {
	t.Parallel()
	capture := newWebhookCapture(t, nil)
	hook, err := sink.NewWebhook(sink.WebhookOptions{URL: capture.server.URL, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := hook.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() without secret error = %v", err)
	}
	if capture.count() != 1 {
		t.Fatalf("delivered %d requests, want 1", capture.count())
	}
	_, headers := capture.request(0)
	if got := headers.Get(sink.HeaderWebhookSignature); got != "" {
		t.Errorf("unsigned request has %s = %q, want empty", sink.HeaderWebhookSignature, got)
	}
	if headers.Get(sink.HeaderWebhookTimestamp) == "" {
		t.Errorf("unsigned request has no %s header", sink.HeaderWebhookTimestamp)
	}

	batchCapture := newWebhookCapture(t, nil)
	batch, err := sink.NewWebhookBatch(sink.WebhookBatchOptions{URL: batchCapture.server.URL, BatchSize: 1, Concurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := batch.Emit(eventRecord()); err != nil {
		t.Fatal(err)
	}
	if err := batch.Close(); err != nil {
		t.Fatal(err)
	}
	if batchCapture.count() != 1 {
		t.Fatalf("batch delivered %d requests, want 1", batchCapture.count())
	}
	_, batchHeaders := batchCapture.request(0)
	if got := batchHeaders.Get(sink.HeaderWebhookSignature); got != "" {
		t.Errorf("unsigned batch has %s = %q, want empty", sink.HeaderWebhookSignature, got)
	}
}

func TestWebhookRetrySignsEachAttemptConsistently(t *testing.T) {
	t.Parallel()
	secret := []byte("retry-secret")
	capture := newWebhookCapture(t, func(attempt int, w http.ResponseWriter, _ []byte) {
		if attempt < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	var tick int
	var mu sync.Mutex
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		tick++
		return time.Unix(1_700_000_000+int64(tick), 0).UTC()
	}
	hook, err := sink.NewWebhook(sink.WebhookOptions{
		URL:            capture.server.URL,
		Secret:         secret,
		BatchSize:      1,
		MaxRetries:     3,
		InitialBackoff: 5 * time.Millisecond,
		Sleep:          func(time.Duration) {},
		Now:            now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := hook.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if capture.count() != 3 {
		t.Fatalf("attempts = %d, want 3", capture.count())
	}
	for i := 0; i < capture.count(); i++ {
		body, headers := capture.request(i)
		ts := headers.Get(sink.HeaderWebhookTimestamp)
		sig := headers.Get(sink.HeaderWebhookSignature)
		if ts == "" || sig == "" {
			t.Fatalf("attempt %d missing timestamp or signature: ts=%q sig=%q", i, ts, sig)
		}
		if !sink.VerifyWebhookSignature(secret, ts, body, sig) {
			t.Errorf("attempt %d signature %q does not verify for timestamp %q and its body", i, sig, ts)
		}
		if strings.Contains(string(body), string(secret)) || strings.Contains(sig, string(secret)) {
			t.Errorf("attempt %d leaked the secret in body or header", i)
		}
	}
}

func TestWebhookRequestTimeout(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	hook, err := sink.NewWebhook(sink.WebhookOptions{
		URL:        srv.URL,
		BatchSize:  1,
		MaxRetries: -1,
		Timeout:    20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = hook.Emit(eventRecord())
	if err == nil {
		t.Fatal("Emit() error = nil, want timeout error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Emit() with 20ms timeout took %s", elapsed)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "timeout") && !strings.Contains(strings.ToLower(err.Error()), "deadline") {
		t.Logf("timeout error text: %v", err)
	}
}

func TestWebhookBatchTimeoutAndBackoff(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	batch, err := sink.NewWebhookBatch(sink.WebhookBatchOptions{
		URL:         srv.URL,
		BatchSize:   1,
		Concurrency: 1,
		MaxRetries:  -1,
		Timeout:     20 * time.Millisecond,
	})
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	if err := batch.Emit(eventRecord()); err != nil {
		srv.Close()
		t.Fatal(err)
	}
	start := time.Now()
	err = batch.Flush()
	if err == nil {
		srv.Close()
		t.Fatal("Flush() error = nil, want timeout error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		srv.Close()
		t.Errorf("Flush() with 20ms timeout took %s", elapsed)
	}
	_ = batch.Close()
	srv.Close()

	capture := newWebhookCapture(t, func(attempt int, w http.ResponseWriter, _ []byte) {
		if attempt == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	var delays []time.Duration
	b2, err := sink.NewWebhookBatch(sink.WebhookBatchOptions{
		URL:            capture.server.URL,
		BatchSize:      1,
		Concurrency:    1,
		MaxRetries:     2,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     25 * time.Millisecond,
		Sleep:          func(d time.Duration) { delays = append(delays, d) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b2.Emit(eventRecord()); err != nil {
		t.Fatal(err)
	}
	if err := b2.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if len(delays) != 1 || delays[0] != 10*time.Millisecond {
		t.Errorf("batch retry delays = %v, want [10ms]", delays)
	}
	if capture.count() != 2 {
		t.Errorf("batch attempts = %d, want 2", capture.count())
	}
}

func TestWebhookBackoffMaxAndJitter(t *testing.T) {
	t.Parallel()
	capture := newWebhookCapture(t, func(_ int, w http.ResponseWriter, _ []byte) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	var delays []time.Duration
	hook, err := sink.NewWebhook(sink.WebhookOptions{
		URL:            capture.server.URL,
		BatchSize:      1,
		MaxRetries:     3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     15 * time.Millisecond,
		Sleep:          func(d time.Duration) { delays = append(delays, d) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := hook.Emit(eventRecord()); err == nil {
		t.Fatal("Emit() error = nil, want exhausted retries")
	}
	want := []time.Duration{10 * time.Millisecond, 15 * time.Millisecond, 15 * time.Millisecond}
	if len(delays) != len(want) {
		t.Fatalf("delays = %v, want %v", delays, want)
	}
	for i := range want {
		if delays[i] != want[i] {
			t.Errorf("delay[%d] = %s, want %s", i, delays[i], want[i])
		}
	}
}
