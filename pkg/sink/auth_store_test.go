package sink

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

func sha256Hex(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func TestAuthenticatorTokenFileReloadAndRevocation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.yaml")
	initial := fmt.Sprintf(`tokens:
  - id: svc-a
    secret_hash: %s
    allowed_contracts: ["CA"]
    rate_limit_per_sec: 100
    burst: 10
  - id: svc-b
    secret_hash: sha256:%s
    allowed_topics: ["transfer"]
`, sha256Hex([]byte("secret-a")), sha256Hex([]byte("secret-b")))
	if err := os.WriteFile(path, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	prom, err := NewPrometheus(PrometheusOptions{})
	if err != nil {
		t.Fatal(err)
	}

	auth, err := NewAuthenticator(AuthenticatorConfig{
		TokenFile: path,
		OnAuth: func(clientID, transport string, outcome AuthOutcome) {
			prom.RecordAuthClient(clientID, transport, string(outcome))
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	p, err := auth.Authenticate(context.Background(), "secret-a", "sse", "127.0.0.1:1")
	if err != nil {
		t.Fatalf("svc-a authenticate: %v", err)
	}
	if p.ClientID != "svc-a" || !p.AllowContract("CA") || p.AllowContract("CB") {
		t.Fatalf("unexpected principal for svc-a: %+v", p)
	}

	// Revoke svc-a by rewriting the token file and watching for reload.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go auth.Watch(ctx)
	time.Sleep(50 * time.Millisecond)

	updated := fmt.Sprintf(`tokens:
  - id: svc-a
    secret_hash: %s
    disabled: true
  - id: svc-b
    secret_hash: %s
`, sha256Hex([]byte("secret-a")), sha256Hex([]byte("secret-b")))
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(updated), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		_, err := auth.Authenticate(context.Background(), "secret-a", "sse", "127.0.0.1:1")
		if err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("svc-a was not revoked after file update")
		}
		time.Sleep(25 * time.Millisecond)
	}

	if _, err := auth.Authenticate(context.Background(), "secret-b", "ws", "127.0.0.1:2"); err != nil {
		t.Fatalf("svc-b should still authenticate: %v", err)
	}

	metrics := prom.gather()
	if !strings.Contains(metrics, `prism_auth_requests_total{client_id="svc-a",transport="sse",outcome="allowed"}`) {
		t.Fatalf("missing per-client allowed metric:\n%s", metrics)
	}
	if !strings.Contains(metrics, `prism_auth_requests_total{client_id="svc-b",transport="ws",outcome="allowed"}`) {
		t.Fatalf("missing per-client ws metric:\n%s", metrics)
	}
}

func TestAuthenticatorRateLimit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.json")
	doc := map[string]any{
		"tokens": []map[string]any{
			{
				"id":                 "burst-1",
				"secret_hash":        sha256Hex([]byte("tok")),
				"rate_limit_per_sec": 0.01,
				"burst":              1,
			},
		},
	}
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := NewAuthenticator(AuthenticatorConfig{TokenFile: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Authenticate(context.Background(), "tok", "sse", ""); err != nil {
		t.Fatalf("first request failed: %v", err)
	}
	if _, err := auth.Authenticate(context.Background(), "tok", "sse", ""); err != ErrRateLimited {
		t.Fatalf("second request err = %v, want ErrRateLimited", err)
	}
}

func TestAuthenticatorJWKSVerification(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwk := jose.JSONWebKey{
		Key:       &priv.PublicKey,
		KeyID:     "key-1",
		Algorithm: string(jose.ES256),
		Use:       "sig",
	}
	jwksServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{jwk}})
	}))
	defer jwksServer.Close()

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: priv}, (&jose.SignerOptions{}).WithHeader("kid", "key-1"))
	if err != nil {
		t.Fatal(err)
	}
	claims := prismJWTClaims{
		Claims: jwt.Claims{
			Issuer:   "https://idp.example",
			Subject:  "jwt-consumer-1",
			Audience: jwt.Audience{"prism"},
			Expiry:   jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
		AllowedContracts: []string{"CA"},
	}
	rawJWT, err := jwt.Signed(signer).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}

	auth, err := NewAuthenticator(AuthenticatorConfig{
		JWKS: JWKSConfig{
			JWKSURL:  jwksServer.URL,
			Issuer:   "https://idp.example",
			Audience: "prism",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	p, err := auth.Authenticate(context.Background(), rawJWT, "grpc", "127.0.0.1:9")
	if err != nil {
		t.Fatalf("valid JWT failed: %v", err)
	}
	if p.ClientID != "jwt-consumer-1" || !p.AllowContract("CA") || p.AllowContract("CB") {
		t.Fatalf("unexpected JWT principal: %+v", p)
	}

	// Wrong audience must fail.
	badAuth, err := NewAuthenticator(AuthenticatorConfig{
		JWKS: JWKSConfig{
			JWKSURL:  jwksServer.URL,
			Issuer:   "https://idp.example",
			Audience: "other-aud",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badAuth.Authenticate(context.Background(), rawJWT, "grpc", ""); err == nil {
		t.Fatal("expected audience mismatch to fail")
	}
}

func TestScopedAuthorizationAcrossSSEWSAndGRPC(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tokens.yaml")
	content := fmt.Sprintf(`tokens:
  - id: only-ca
    secret_hash: %s
    allowed_contracts: ["CA"]
`, sha256Hex([]byte("tok-ca")))
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	auth, err := NewAuthenticator(AuthenticatorConfig{TokenFile: path})
	if err != nil {
		t.Fatal(err)
	}

	// 1. SSE scope enforcement
	sseSink := NewSseServerSink()
	sseSink.SetAuthenticator(auth)
	sseServer := httptest.NewServer(sseSink)
	defer sseServer.Close()
	defer sseSink.Close()

	reqForbidden, _ := http.NewRequest(http.MethodGet, sseServer.URL+"/events?contract=CB", nil)
	reqForbidden.Header.Set("Authorization", "Bearer tok-ca")
	resp, err := http.DefaultClient.Do(reqForbidden)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("SSE disallowed contract status = %d, want 403", resp.StatusCode)
	}

	reqAllowed, _ := http.NewRequest(http.MethodGet, sseServer.URL+"/events", nil)
	reqAllowed.Header.Set("Authorization", "Bearer tok-ca")
	sseResp, err := http.DefaultClient.Do(reqAllowed)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sseResp.Body.Close() }()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE allowed status = %d, want 200", sseResp.StatusCode)
	}
	if err := sseSink.Emit(broadcastRecord("1", "CB", "T")); err != nil {
		t.Fatal(err)
	}
	if err := sseSink.Emit(broadcastRecord("2", "CA", "T")); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(sseResp.Body)
	var gotSSE string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "id: ") {
			gotSSE = strings.TrimPrefix(line, "id: ")
			break
		}
	}
	if gotSSE != "2" {
		t.Fatalf("SSE delivered record id %q, want 2 (CB should be filtered)", gotSSE)
	}

	// 2. WebSocket scope enforcement
	wsSink := NewWebSocketServerSink()
	wsSink.SetAuthenticator(auth)
	wsServer := httptest.NewServer(wsSink)
	defer wsServer.Close()
	defer wsSink.Close()

	wsURL := "ws" + strings.TrimPrefix(wsServer.URL, "http") + "/ws"
	wsConn, resp, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer tok-ca"}})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wsConn.Close() }()

	if err := wsConn.WriteJSON(map[string]any{"action": "subscribe", "contract": "CB"}); err != nil {
		t.Fatal(err)
	}
	wsReply := readWS(t, wsConn)
	if wsReply["code"] != "forbidden" {
		t.Fatalf("WS disallowed subscribe reply = %v, want code=forbidden", wsReply)
	}
	if err := wsSink.Emit(broadcastRecord("10", "CB", "T")); err != nil {
		t.Fatal(err)
	}
	if err := wsSink.Emit(broadcastRecord("11", "CA", "T")); err != nil {
		t.Fatal(err)
	}
	if got := readWS(t, wsConn); got["id"] != "11" {
		t.Fatalf("WS delivered record %v, want id=11", got)
	}

	// 3. gRPC scope enforcement
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSink := NewGRPCSink()
	grpcSink.SetAuthenticator(auth)
	srv := grpc.NewServer(
		grpc.ChainUnaryInterceptor(MultiAuthUnaryInterceptor(auth)),
		grpc.ChainStreamInterceptor(MultiAuthStreamInterceptor(auth)),
	)
	prismpb.RegisterPrismStreamServer(srv, grpcSink)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	defer grpcSink.Close()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := prismpb.NewPrismStreamClient(conn)

	gctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer tok-ca")
	deniedStream, err := client.StreamEvents(gctx, &prismpb.EventRequest{ContractId: "CB"})
	if err == nil {
		_, err = deniedStream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("gRPC disallowed contract code = %v, want PermissionDenied", status.Code(err))
	}

	ledgerStream, err := client.StreamLedgers(gctx, &prismpb.LedgerRequest{})
	if err == nil {
		_, err = ledgerStream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("gRPC scoped StreamLedgers code = %v, want PermissionDenied", status.Code(err))
	}
}
