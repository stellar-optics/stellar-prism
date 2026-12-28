package state

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type poolTestServer struct {
	lis                net.Listener
	accepts            atomic.Int32
	mu                 sync.Mutex
	kv                 map[string]string
	hangGet            time.Duration
	closeAfterResponse bool
	wg                 sync.WaitGroup
}

func startPoolTestServer(t *testing.T, hangGet time.Duration, closeAfterResponse bool) *poolTestServer {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &poolTestServer{lis: lis, kv: make(map[string]string), hangGet: hangGet, closeAfterResponse: closeAfterResponse}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			s.accepts.Add(1)
			s.wg.Add(1)
			go func(c net.Conn) {
				defer s.wg.Done()
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPCommand(r)
					if err != nil {
						return
					}
					if len(args) == 0 {
						continue
					}
					switch strings.ToUpper(args[0]) {
					case "PING":
						writeRESPSimple(c, "PONG")
					case "SET":
						s.mu.Lock()
						s.kv[args[1]] = args[2]
						s.mu.Unlock()
						writeRESPSimple(c, "OK")
					case "GET":
						if s.hangGet > 0 {
							time.Sleep(s.hangGet)
						}
						s.mu.Lock()
						v, ok := s.kv[args[1]]
						s.mu.Unlock()
						if !ok {
							_, _ = io.WriteString(c, "$-1\r\n")
						} else {
							writeRESPBulk(c, v)
						}
					case "SELECT", "AUTH":
						writeRESPSimple(c, "OK")
					default:
						writeRESPError(c, "ERR unsupported")
					}
					if s.closeAfterResponse {
						return
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = lis.Close()
		s.wg.Wait()
	})
	return s
}

func (s *poolTestServer) url() string { return "redis://" + s.lis.Addr().String() + "/0" }

func TestRedisClientReusesPooledConnections(t *testing.T) {
	srv := startPoolTestServer(t, 0, false)
	client, err := NewRedisClientWithOptions(srv.url(), RedisOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("k%d", i)
		if err := client.Set(ctx, key, "v", 0); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
		if _, err := client.Get(ctx, key); err != nil {
			t.Fatalf("Get %d: %v", i, err)
		}
	}
	if got := srv.accepts.Load(); got != 1 {
		t.Fatalf("server accepted %d connections, want 1 (connections not reused)", got)
	}
}

func TestRedisClientAppliesDefaultDeadlineWithoutContextDeadline(t *testing.T) {
	srv := startPoolTestServer(t, 500*time.Millisecond, false)
	client, err := NewRedisClientWithOptions(srv.url(), RedisOptions{Timeout: 80 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	start := time.Now()
	_, err = client.Get(context.Background(), "k")
	if err == nil {
		t.Fatal("Get without context deadline did not time out on a hanging server")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("Get returned after %v, want default timeout to fire sooner", elapsed)
	}
}

func TestRedisClientReplacesDeadPooledConnection(t *testing.T) {
	srv := startPoolTestServer(t, 0, true)
	client, err := NewRedisClientWithOptions(srv.url(), RedisOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	if err := client.Set(ctx, "k", "v", 0); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// The server closed the connection after the reply. The next command must
	// detect the stale pooled connection, dial a fresh one and succeed.
	got, err := client.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get after server closed pooled connection: %v", err)
	}
	if got != "v" {
		t.Fatalf("Get = %q, want v", got)
	}
	if got := srv.accepts.Load(); got < 2 {
		t.Fatalf("server accepted %d connections, want a replacement dial", got)
	}
}

func TestRedisClientDiscardsExpiredIdleConnections(t *testing.T) {
	srv := startPoolTestServer(t, 0, false)
	client, err := NewRedisClientWithOptions(srv.url(), RedisOptions{IdleTimeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	if err := client.Set(ctx, "k", "v", 0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := client.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if got := srv.accepts.Load(); got != 2 {
		t.Fatalf("server accepted %d connections, want 2 (expired idle connection not replaced)", got)
	}
}

func BenchmarkRedisClientPooledGet(b *testing.B) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					args, err := readRESPCommand(r)
					if err != nil {
						return
					}
					if len(args) > 0 && strings.EqualFold(args[0], "GET") {
						writeRESPBulk(c, "value")
					} else {
						writeRESPSimple(c, "OK")
					}
				}
			}(conn)
		}
	}()
	client, err := NewRedisClientWithOptions("redis://"+lis.Addr().String()+"/0", RedisOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	if _, err := client.Get(ctx, "k"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.Get(ctx, "k"); err != nil {
			b.Fatal(err)
		}
	}
}
