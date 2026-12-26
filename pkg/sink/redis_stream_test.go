package sink_test

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type fakeRedisServer struct {
	ln       net.Listener
	mu       sync.Mutex
	auths    []string
	selects  []string
	entries  [][]string
	lastID   string
	password string
	quit     chan struct{}
}

func startFakeRedisServer(t *testing.T, password string) *fakeRedisServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	s := &fakeRedisServer{
		ln:       ln,
		password: password,
		quit:     make(chan struct{}),
	}
	go s.serve()
	t.Cleanup(func() {
		close(s.quit)
		_ = ln.Close()
	})
	return s
}

func (s *fakeRedisServer) addr() string { return s.ln.Addr().String() }

func (s *fakeRedisServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *fakeRedisServer) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	rd := bufio.NewReader(conn)
	for {
		args, err := readRESPArray(rd)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "AUTH":
			s.mu.Lock()
			s.auths = append(s.auths, strings.Join(args[1:], ":"))
			s.mu.Unlock()
			if s.password != "" && args[len(args)-1] != s.password {
				_, _ = io.WriteString(conn, "-WRONGPASS invalid password\r\n")
				continue
			}
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "SELECT":
			s.mu.Lock()
			if len(args) > 1 {
				s.selects = append(s.selects, args[1])
			}
			s.mu.Unlock()
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "XADD":
			// XADD <key> [MAXLEN ~ <n>] <id> field val ...
			idIdx := 2
			if len(args) > 4 && strings.ToUpper(args[2]) == "MAXLEN" {
				idIdx = 5
			}
			id := args[idIdx]
			s.mu.Lock()
			if id != "*" && s.lastID != "" && compareStreamIDs(id, s.lastID) <= 0 {
				s.mu.Unlock()
				_, _ = io.WriteString(conn, "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
				continue
			}
			if id == "*" {
				id = fmt.Sprintf("1000-%d", len(s.entries)+1)
			}
			s.lastID = id
			s.entries = append(s.entries, args)
			s.mu.Unlock()
			_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(id), id)
		default:
			_, _ = io.WriteString(conn, "-ERR unknown command\r\n")
		}
	}
}

func compareStreamIDs(a, b string) int {
	ap := strings.SplitN(a, "-", 2)
	bp := strings.SplitN(b, "-", 2)
	am, _ := strconv.ParseUint(ap[0], 10, 64)
	bm, _ := strconv.ParseUint(bp[0], 10, 64)
	if am != bm {
		if am < bm {
			return -1
		}
		return 1
	}
	as, _ := strconv.ParseUint(ap[1], 10, 64)
	bs, _ := strconv.ParseUint(bp[1], 10, 64)
	if as < bs {
		return -1
	}
	if as > bs {
		return 1
	}
	return 0
}

func readRESPArray(rd *bufio.Reader) ([]string, error) {
	line, err := rd.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for range n {
		hdr, err := rd.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		sz, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(rd, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:sz]))
	}
	return out, nil
}

func TestRedisStreamSinkIntegrationAgainstFakeRedis(t *testing.T) {
	t.Parallel()

	srv := startFakeRedisServer(t, "s3cr3t")
	rs, err := sink.NewRedisStreamSink(sink.RedisStreamOptions{
		URL:    fmt.Sprintf("redis://default:s3cr3t@%s/2", srv.addr()),
		Stream: "prism:events",
		MaxLen: 1000,
	})
	if err != nil {
		t.Fatalf("NewRedisStreamSink() error = %v", err)
	}
	defer func() { _ = rs.Close() }()

	r1 := stream.Record{
		Kind:     stream.KindEvent,
		ID:       "0000000100-0000000001-0000000000",
		Sequence: 100,
		Event:    &stream.Event{ContractID: "C1", TxHash: "tx1"},
	}
	r2 := stream.Record{
		Kind:     stream.KindEvent,
		ID:       "0000000100-0000000002-0000000001",
		Sequence: 100,
		Event:    &stream.Event{ContractID: "C2", TxHash: "tx2"},
	}

	if err := rs.EmitBatch([]stream.Record{r1, r2}); err != nil {
		t.Fatalf("EmitBatch() error = %v", err)
	}
	// Replay r1: idempotent ID should be skipped without error.
	if err := rs.Emit(r1); err != nil {
		t.Fatalf("replay Emit(r1) error = %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.auths) == 0 || srv.auths[0] != "default:s3cr3t" {
		t.Errorf("auths = %v, want default:s3cr3t", srv.auths)
	}
	if len(srv.selects) == 0 || srv.selects[0] != "2" {
		t.Errorf("selects = %v, want [2]", srv.selects)
	}
	if len(srv.entries) != 2 {
		t.Fatalf("entries = %d, want 2 (duplicate skipped)", len(srv.entries))
	}
	got := strings.Join(srv.entries[0], " ")
	if !strings.Contains(got, "XADD prism:events MAXLEN ~ 1000 100-1000000") {
		t.Errorf("first XADD = %q", got)
	}
}
