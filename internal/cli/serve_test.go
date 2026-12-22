package cli

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestSuperviseServeRestartsAfterPanic(t *testing.T) {
	var calls int
	var delays []time.Duration
	var stderr bytes.Buffer
	err := superviseServe(context.Background(), 1, &stderr, func() error {
		calls++
		if calls == 1 {
			panic("injected crash")
		}
		return nil
	}, func(_ context.Context, delay time.Duration) error {
		delays = append(delays, delay)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("run called %d times, want 2", calls)
	}
	if len(delays) != 1 || delays[0] != 5*time.Second {
		t.Fatalf("restart delays = %v, want [5s]", delays)
	}
	if !strings.Contains(stderr.String(), "recovered panic") || !strings.Contains(stderr.String(), "injected crash") {
		t.Fatalf("restart was not logged: %s", stderr.String())
	}
}

func TestSuperviseServeStopsAtMaxRestarts(t *testing.T) {
	var calls int
	err := superviseServe(context.Background(), 1, io.Discard, func() error {
		calls++
		panic("injected crash")
	}, func(context.Context, time.Duration) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "restart limit 1 reached") {
		t.Fatalf("supervisor error = %v, want restart limit error", err)
	}
	if calls != 2 {
		t.Fatalf("run called %d times, want 2", calls)
	}
}

func TestSuperviseServeRejectsNegativeMaxRestarts(t *testing.T) {
	called := false
	err := superviseServe(context.Background(), -1, io.Discard, func() error {
		called = true
		return nil
	}, func(context.Context, time.Duration) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "--max-restarts must not be negative") {
		t.Fatalf("supervisor error = %v, want invalid restart limit", err)
	}
	if called {
		t.Fatal("run called with invalid restart limit")
	}
}

func TestServeRestartDelayGrowsAndCaps(t *testing.T) {
	for _, test := range []struct {
		restarts int
		want     time.Duration
	}{
		{restarts: 1, want: 5 * time.Second},
		{restarts: 2, want: 10 * time.Second},
		{restarts: 3, want: 20 * time.Second},
		{restarts: 10, want: 5 * time.Minute},
	} {
		if got := serveRestartDelay(test.restarts); got != test.want {
			t.Errorf("serveRestartDelay(%d) = %s, want %s", test.restarts, got, test.want)
		}
	}
}

func generateTestCert(t *testing.T, commonName string) ([]byte, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey error: %v", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject: pkix.Name{
			CommonName: commonName,
		},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate error: %v", err)
	}

	certPem := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})

	privBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey error: %v", err)
	}
	keyPem := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: privBytes})

	return certPem, keyPem
}

func TestBroadcastCLIFlagsAndServe(t *testing.T) {
	for _, args := range [][]string{
		{"events", "--serve-sse", "127.0.0.1:0"},
		{"serve", "--sse", "127.0.0.1:0"},
		{"serve", "--ws", "127.0.0.1:0"},
		{"serve", "--sse", "127.0.0.1:0", "--ws", "127.0.0.1:0", "--batch"},
	} {
		srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 1))
		withFake(t, srv)
		args = append(args, "--from", "100", "--limit", "1", "--json", "--raw")
		stdout, stderr, err := run(t, args...)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(stdout, `"kind":"event"`) || !strings.Contains(stderr, "broadcast listening at") {
			t.Fatalf("stdout=%s stderr=%s", stdout, stderr)
		}
	}
	if _, _, err := run(t, "serve"); err == nil {
		t.Fatal("serve accepted no listeners")
	}
	for _, args := range [][]string{{"ledgers", "--consensus", "--backfill-workers", "2"}, {"ledgers", "--expected-validator", "GEXPECTED"}} {
		if _, _, err := run(t, args...); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}

func TestBroadcastOccupiedPortAndCleanup(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	out := stream.SinkFunc(func(stream.Record) error { return nil })
	if _, _, err := startBroadcasts(ctx, &globalFlags{serveSSE: listener.Addr().String()}, out, io.Discard, cancel); err == nil {
		t.Fatal("accepted occupied port")
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	sink, closeServers, err := startBroadcasts(ctx, &globalFlags{serveSSE: addr}, out, io.Discard, cancel)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Emit(stream.Record{ID: "1", Kind: stream.KindLedger, Close: &stream.LedgerClose{}}); err != nil {
		t.Fatal(err)
	}
	closeServers()
	rebound, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listener leaked: %v", err)
	}
	_ = rebound.Close()
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, commonName string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca *testCA) issue(t *testing.T, commonName string, usages []x509.ExtKeyUsage) ([]byte, []byte, tls.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano() + 1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           usages,
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return certPEM, keyPEM, pair
}

func TestServeMTLSWithClientCA(t *testing.T) {
	tempDir := t.TempDir()
	ca := newTestCA(t, "prism-test-ca")
	serverCert, serverKey, _ := ca.issue(t, "prism-server", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	clientCert, clientKey, clientPair := ca.issue(t, "prism-client", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	caPath := filepath.Join(tempDir, "ca.pem")
	serverCertPath := filepath.Join(tempDir, "server.crt")
	serverKeyPath := filepath.Join(tempDir, "server.key")
	clientCertPath := filepath.Join(tempDir, "client.crt")
	clientKeyPath := filepath.Join(tempDir, "client.key")
	for path, data := range map[string][]byte{
		caPath: ca.pem, serverCertPath: serverCert, serverKeyPath: serverKey,
		clientCertPath: clientCert, clientKeyPath: clientKey,
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if _, _, err := run(t, "serve", "--sse", "127.0.0.1:0", "--tls-client-ca", caPath); err == nil {
		t.Fatal("--tls-client-ca without --tls-cert/--tls-key was accepted")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()

	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	out := stream.SinkFunc(func(stream.Record) error { return nil })
	g := &globalFlags{
		serveSSE:    addr,
		tlsCert:     serverCertPath,
		tlsKey:      serverKeyPath,
		tlsClientCA: caPath,
	}
	_, cleanup, err := startBroadcasts(ctx, g, out, io.Discard, cancel)
	if err != nil {
		t.Fatalf("startBroadcasts() error = %v", err)
	}
	defer cleanup()

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca.pem) {
		t.Fatal("failed to load test CA")
	}
	noCertTransport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}}
	defer noCertTransport.CloseIdleConnections()
	noCert := &http.Client{Transport: noCertTransport, Timeout: 3 * time.Second}
	req, _ := http.NewRequest(http.MethodGet, "https://"+addr+"/events", nil)
	if resp, err := noCert.Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("mTLS endpoint accepted a client without a certificate")
	}

	_ = clientCertPath
	_ = clientKeyPath
	clientTLS := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{clientPair}}
	goodTransport := &http.Transport{TLSClientConfig: clientTLS}
	defer goodTransport.CloseIdleConnections()
	good := &http.Client{Transport: goodTransport, Timeout: 3 * time.Second}
	streamCtx, streamCancel := context.WithCancel(context.Background())
	req, _ = http.NewRequestWithContext(streamCtx, http.MethodGet, "https://"+addr+"/events", nil)
	resp, err := good.Do(req)
	if err != nil {
		streamCancel()
		t.Fatalf("mTLS endpoint rejected a valid client certificate: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		streamCancel()
		t.Fatalf("mTLS status = %d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()
	streamCancel()
}

func TestServeTLSFlags(t *testing.T) {
	tempDir := t.TempDir()
	certPath := filepath.Join(tempDir, "cert.pem")
	keyPath := filepath.Join(tempDir, "key.pem")

	certPem, keyPem := generateTestCert(t, "127.0.0.1")
	if err := os.WriteFile(certPath, certPem, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPem, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Partial TLS flags must be rejected
	if _, _, err := run(t, "serve", "--sse", "127.0.0.1:0", "--tls-cert", certPath); err == nil {
		t.Fatal("expected error when only --tls-cert is provided without --tls-key")
	}

	// 2. Both flags valid with dynamic reload enabled
	srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 1))
	withFake(t, srv)

	stdout, stderr, err := run(t, "serve",
		"--sse", "127.0.0.1:0",
		"--tls-cert", certPath,
		"--tls-key", keyPath,
		"--tls-auto-reload",
		"--from", "100",
		"--limit", "1",
		"--json",
		"--raw",
	)
	if err != nil {
		t.Fatalf("serve with TLS failed: %v, stderr: %s", err, stderr)
	}
	if !strings.Contains(stderr, "https://") {
		t.Errorf("expected https listener in stderr: %s", stderr)
	}
	if !strings.Contains(stdout, `"kind":"event"`) {
		t.Errorf("expected event record in stdout: %s", stdout)
	}
}

func TestTransactionMemoCLI(t *testing.T) {
	var transactions []protocol.TransactionInfo
	for i, text := range []string{"skip", "invoice:\x00é", "invoice:second"} {
		var e xdr.TransactionEnvelope
		if err := xdr.SafeUnmarshalBase64(cliUploadEnvelope(t, []byte{0, 97, 115, 109}), &e); err != nil {
			t.Fatal(err)
		}
		e.V1.Tx.Memo = xdr.MemoText(text)
		encoded, err := xdr.MarshalBase64(e)
		if err != nil {
			t.Fatal(err)
		}
		transactions = append(transactions, protocol.TransactionInfo{TransactionDetails: protocol.TransactionDetails{Ledger: 100, ApplicationOrder: int32(i + 1), EnvelopeXDR: encoded}})
	}
	transactions[0].Status = protocol.TransactionStatusSuccess
	transactions[1].Status = protocol.TransactionStatusSuccess
	transactions[2].Status = protocol.TransactionStatusFailed
	withFake(t, fakerpc.NewTransactionServer(transactions))
	stdout, _, err := run(t, "transactions", "--from", "100", "--memo", "invoice:", "--json", "--raw")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(stdout, `"kind":"transaction"`) != 2 || !strings.Contains(stdout, `"value":"invoice:é"`) || strings.Contains(stdout, `"value":"skip"`) {
		t.Fatal(stdout)
	}
}

func TestTransactionMemoCombinesWithStatusAndCursorState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursor.jsonl")
	var transactions []protocol.TransactionInfo
	for i, text := range []string{"invoice:paid", "other", "invoice:failed"} {
		var e xdr.TransactionEnvelope
		if err := xdr.SafeUnmarshalBase64(cliUploadEnvelope(t, []byte{0, 97, 115, 109}), &e); err != nil {
			t.Fatal(err)
		}
		e.V1.Tx.Memo = xdr.MemoText(text)
		encoded, err := xdr.MarshalBase64(e)
		if err != nil {
			t.Fatal(err)
		}
		status := protocol.TransactionStatusSuccess
		if i == 2 {
			status = protocol.TransactionStatusFailed
		}
		transactions = append(transactions, protocol.TransactionInfo{TransactionDetails: protocol.TransactionDetails{Ledger: 100, ApplicationOrder: int32(i + 1), EnvelopeXDR: encoded, Status: status}})
	}
	withFake(t, fakerpc.NewTransactionServer(transactions))
	for _, prefix := range []string{"invoice:", "other"} {
		stdout, _, err := run(t, "transactions", "--from", "100", "--memo", prefix, "--status", "success", "--json", "--raw", "--state-file", path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(stdout, `"kind":"transaction"`) != 1 || strings.Contains(stdout, "invoice:failed") {
			t.Fatal(stdout)
		}
		key := stateKey("transactions", "status=success", "memo="+prefix)
		if entries := stateEntries(t, path, key); len(entries) == 0 {
			t.Fatalf("no cursor for %s", key)
		}
	}
	// Existing unfiltered checkpoints retain their original state key.
	if _, _, err := run(t, "transactions", "--from", "100", "--json", "--raw", "--state-file", path); err != nil {
		t.Fatal(err)
	}
	if entries := stateEntries(t, path, "transactions"); len(entries) == 0 {
		t.Fatal("default cursor key changed")
	}
}

func TestServeTokenCommand(t *testing.T) {
	stdout, _, err := run(t, "serve", "token",
		"--serve-auth-token", "mint-secret",
		"--serve-token-ttl", "10m",
		"--serve-token-scope", "sse",
	)
	if err != nil {
		t.Fatalf("Execute(serve token) error = %v", err)
	}
	tok := strings.TrimSpace(stdout)
	if !sink.VerifyServeToken("mint-secret", tok, "sse", time.Now()) {
		t.Errorf("VerifyServeToken(sse) = false for minted token %q", tok)
	}
	if sink.VerifyServeToken("mint-secret", tok, "ws", time.Now()) {
		t.Errorf("VerifyServeToken(ws) = true for sse-scoped token %q", tok)
	}
}
