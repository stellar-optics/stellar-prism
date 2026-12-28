package state

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type fakeRESPServer struct {
	lis     net.Listener
	mu      sync.Mutex
	handler func(conn net.Conn, args []string)
	wg      sync.WaitGroup
	conns   map[net.Conn]struct{}
}

func startFakeRESPServer(t *testing.T, tlsCfg *tls.Config, handler func(conn net.Conn, args []string)) *fakeRESPServer {
	t.Helper()
	var lis net.Listener
	var err error
	if tlsCfg != nil {
		lis, err = tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	} else {
		lis, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeRESPServer{lis: lis, handler: handler, conns: make(map[net.Conn]struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer func() {
					_ = c.Close()
					s.mu.Lock()
					delete(s.conns, c)
					s.mu.Unlock()
				}()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPCommand(r)
					if err != nil {
						return
					}
					s.mu.Lock()
					h := s.handler
					s.mu.Unlock()
					h(c, args)
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = lis.Close()
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *fakeRESPServer) addr() string { return s.lis.Addr().String() }

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(hdr, "\r\n")
		if !strings.HasPrefix(hdr, "$") {
			return nil, fmt.Errorf("expected bulk string, got %q", hdr)
		}
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func writeRESPSimple(w io.Writer, s string) {
	_, _ = fmt.Fprintf(w, "+%s\r\n", s)
}

func writeRESPError(w io.Writer, s string) {
	_, _ = fmt.Fprintf(w, "-%s\r\n", s)
}

func writeRESPBulk(w io.Writer, s string) {
	_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(s), s)
}

func writeRESPArray(w io.Writer, items ...string) {
	_, _ = fmt.Fprintf(w, "*%d\r\n", len(items))
	for _, it := range items {
		writeRESPBulk(w, it)
	}
}

func generateTestPKI(t *testing.T) (caFile, clientCertFile, clientKeyFile string, serverTLS *tls.Config) {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "prism-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}

	signLeaf := func(cn string, ip net.IP) (tls.Certificate, string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(time.Now().UnixNano()),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		}
		if ip != nil {
			tmpl.IPAddresses = []net.IP{ip}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		cFile := filepath.Join(dir, cn+".crt")
		kFile := filepath.Join(dir, cn+".key")
		if err := os.WriteFile(cFile, certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(kFile, keyPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return pair, cFile, kFile
	}

	srvPair, _, _ := signLeaf("redis-server", net.ParseIP("127.0.0.1"))
	_, clientCertFile, clientKeyFile = signLeaf("redis-client", nil)

	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	serverTLS = &tls.Config{
		Certificates: []tls.Certificate{srvPair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}
	return caFile, clientCertFile, clientKeyFile, serverTLS
}

func TestRedisCustomCAAndMTLS(t *testing.T) {
	caFile, certFile, keyFile, srvTLS := generateTestPKI(t)

	var mu sync.Mutex
	kv := make(map[string]string)
	srv := startFakeRESPServer(t, srvTLS, func(conn net.Conn, args []string) {
		if len(args) == 0 {
			return
		}
		switch strings.ToUpper(args[0]) {
		case "SET":
			mu.Lock()
			kv[args[1]] = args[2]
			mu.Unlock()
			writeRESPSimple(conn, "OK")
		case "GET":
			mu.Lock()
			val, ok := kv[args[1]]
			mu.Unlock()
			if !ok {
				_, _ = io.WriteString(conn, "$-1\r\n")
				return
			}
			writeRESPBulk(conn, val)
		default:
			writeRESPError(conn, "ERR unsupported")
		}
	})

	// Without custom CA / client cert, dialing must fail.
	noTLSClient, err := NewRedisClient("rediss://" + srv.addr() + "/0")
	if err != nil {
		t.Fatal(err)
	}
	if err := noTLSClient.Set(context.Background(), "k", "v", 0); err == nil {
		t.Fatal("expected mTLS server to reject connection without custom CA/client cert")
	}

	// With custom CA and client cert/key, operations succeed.
	mtlsClient, err := NewRedisClientWithOptions("rediss://"+srv.addr()+"/0", RedisOptions{
		CAFile:   caFile,
		CertFile: certFile,
		KeyFile:  keyFile,
	})
	if err != nil {
		t.Fatalf("NewRedisClientWithOptions mTLS: %v", err)
	}
	if err := mtlsClient.Set(context.Background(), "k", "hello-mtls", 0); err != nil {
		t.Fatalf("mTLS Set: %v", err)
	}
	got, err := mtlsClient.Get(context.Background(), "k")
	if err != nil {
		t.Fatalf("mTLS Get: %v", err)
	}
	if got != "hello-mtls" {
		t.Fatalf("mTLS Get = %q, want hello-mtls", got)
	}
}

type fakeTestClock struct {
	now time.Time
}

func (c *fakeTestClock) Now() time.Time { return c.now }
func (c *fakeTestClock) Sleep(_ context.Context, d time.Duration) error {
	c.now = c.now.Add(d)
	return nil
}

func TestRedisSentinelFailoverPreservesLeaseInvariants(t *testing.T) {
	var stateMu sync.Mutex
	sharedLeaseVal := ""
	master1Demoted := false

	handleDataNode := func(isNode1 bool) func(net.Conn, []string) {
		return func(conn net.Conn, args []string) {
			if len(args) == 0 {
				return
			}
			cmd := strings.ToUpper(args[0])
			stateMu.Lock()
			demoted := isNode1 && master1Demoted
			stateMu.Unlock()

			if demoted && (cmd == "SET" || cmd == "EVAL" || cmd == "DEL") {
				writeRESPError(conn, "READONLY You can't write against a read only replica.")
				return
			}
			switch cmd {
			case "GET":
				stateMu.Lock()
				val := sharedLeaseVal
				stateMu.Unlock()
				if val == "" {
					_, _ = io.WriteString(conn, "$-1\r\n")
					return
				}
				writeRESPBulk(conn, val)
			case "SET":
				if len(args) >= 4 && strings.ToUpper(args[3]) == "NX" {
					stateMu.Lock()
					if sharedLeaseVal != "" {
						stateMu.Unlock()
						_, _ = io.WriteString(conn, "$-1\r\n")
						return
					}
					sharedLeaseVal = args[2]
					stateMu.Unlock()
					writeRESPSimple(conn, "OK")
					return
				}
				stateMu.Lock()
				sharedLeaseVal = args[2]
				stateMu.Unlock()
				writeRESPSimple(conn, "OK")
			case "EVAL":
				// Lease Lua scripts: keys[1]=key, args[1]=expected, args[2]=newVal
				if len(args) >= 6 {
					expected := args[4]
					newVal := args[5]
					stateMu.Lock()
					if sharedLeaseVal != expected {
						stateMu.Unlock()
						_, _ = fmt.Fprintf(conn, ":0\r\n")
						return
					}
					sharedLeaseVal = newVal
					stateMu.Unlock()
					_, _ = fmt.Fprintf(conn, ":1\r\n")
					return
				}
				_, _ = fmt.Fprintf(conn, ":0\r\n")
			default:
				writeRESPSimple(conn, "OK")
			}
		}
	}

	node1 := startFakeRESPServer(t, nil, handleDataNode(true))
	node2 := startFakeRESPServer(t, nil, handleDataNode(false))

	var sentinelMu sync.Mutex
	activeMaster := node1.addr()
	sentinel := startFakeRESPServer(t, nil, func(conn net.Conn, args []string) {
		if len(args) >= 3 && strings.EqualFold(args[0], "SENTINEL") && strings.EqualFold(args[1], "get-master-addr-by-name") && args[2] == "mymaster" {
			sentinelMu.Lock()
			m := activeMaster
			sentinelMu.Unlock()
			host, port, _ := net.SplitHostPort(m)
			writeRESPArray(conn, host, port)
			return
		}
		writeRESPError(conn, "ERR unknown sentinel command")
	})

	client, err := NewRedisClientWithOptions("", RedisOptions{
		SentinelAddrs:      []string{sentinel.addr()},
		SentinelMasterName: "mymaster",
	})
	if err != nil {
		t.Fatalf("Sentinel NewRedisClientWithOptions: %v", err)
	}

	clock := &fakeTestClock{now: time.Unix(1000, 0)}
	backend, err := NewRedisLeaseBackend(client, "prism:ha:sentinel", clock)
	if err != nil {
		t.Fatal(err)
	}

	rec1, ok, err := backend.Acquire(context.Background(), "node-a", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("initial Acquire: ok=%v err=%v", ok, err)
	}
	if rec1.Epoch != 1 {
		t.Fatalf("initial Epoch = %d, want 1", rec1.Epoch)
	}

	// Simulate failover: node1 becomes READONLY and Sentinel promotes node2.
	stateMu.Lock()
	master1Demoted = true
	stateMu.Unlock()
	sentinelMu.Lock()
	activeMaster = node2.addr()
	sentinelMu.Unlock()

	clock.now = clock.now.Add(2 * time.Second)
	rec2, ok, err := backend.Renew(context.Background(), "node-a", rec1.Epoch, 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("Renew across Sentinel failover: ok=%v err=%v", ok, err)
	}
	if rec2.Holder != "node-a" || rec2.Epoch != rec1.Epoch {
		t.Fatalf("lease invariant broken across failover: got %+v, want holder=node-a epoch=%d", rec2, rec1.Epoch)
	}

	// Verify another holder cannot steal the active lease after failover.
	_, stolen, err := backend.Acquire(context.Background(), "node-b", 10*time.Second)
	if err != nil {
		t.Fatalf("competing Acquire err = %v", err)
	}
	if stolen {
		t.Fatal("competing node-b stole active lease after Sentinel failover")
	}

	// Verify stored record JSON matches stream.LeaseRecord.
	var stored stream.LeaseRecord
	stateMu.Lock()
	_ = json.Unmarshal([]byte(sharedLeaseVal), &stored)
	stateMu.Unlock()
	if stored.Holder != "node-a" || stored.Epoch != rec1.Epoch {
		t.Fatalf("stored lease record = %+v", stored)
	}
}

func TestRedisClusterMovedAndAskRedirects(t *testing.T) {
	var sawAsking bool
	node2 := startFakeRESPServer(t, nil, func(conn net.Conn, args []string) {
		switch strings.ToUpper(args[0]) {
		case "ASKING":
			sawAsking = true
			writeRESPSimple(conn, "OK")
		case "GET":
			writeRESPBulk(conn, "from-node2")
		case "SET":
			writeRESPSimple(conn, "OK")
		}
	})

	node1 := startFakeRESPServer(t, nil, func(conn net.Conn, args []string) {
		switch strings.ToUpper(args[0]) {
		case "GET":
			writeRESPError(conn, "MOVED 1234 "+node2.addr())
		case "SET":
			writeRESPError(conn, "ASK 5678 "+node2.addr())
		}
	})

	client, err := NewRedisClientWithOptions("redis://"+node1.addr()+"/0", RedisOptions{Cluster: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Set(context.Background(), "k", "v", 0); err != nil {
		t.Fatalf("Cluster ASK Set: %v", err)
	}
	if !sawAsking {
		t.Fatal("expected ASKING command before redirected SET")
	}
	got, err := client.Get(context.Background(), "k")
	if err != nil {
		t.Fatalf("Cluster MOVED Get: %v", err)
	}
	if got != "from-node2" {
		t.Fatalf("Cluster Get = %q, want from-node2", got)
	}
}
