package state

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

func decodeRESP(t *testing.T, raw string, limits RESPLimits) (any, error) {
	t.Helper()
	br := bufio.NewReaderSize(strings.NewReader(raw), 64)
	return newRESPDecoder(br, limits).read()
}

func TestRESPDecoderValidReplies(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want any
	}{
		{"simple", "+OK\r\n", "OK"},
		{"integer", ":42\r\n", int64(42)},
		{"bulk", "$3\r\nfoo\r\n", "foo"},
		{"empty bulk", "$0\r\n\r\n", ""},
		{"nil bulk", "$-1\r\n", nil},
		{"nil array", "*-1\r\n", nil},
		{"array", "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n", []any{"GET", "key"}},
		{"nested", "*2\r\n*1\r\n:7\r\n+OK\r\n", []any{[]any{int64(7)}, "OK"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeRESP(t, tt.raw, DefaultRESPLimits())
			if err != nil {
				t.Fatalf("read() error = %v", err)
			}
			if !equalRESP(got, tt.want) {
				t.Fatalf("read() = %#v, want %#v", got, tt.want)
			}
		})
	}
}

func equalRESP(a, b any) bool {
	switch av := a.(type) {
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !equalRESP(av[i], bv[i]) {
				return false
			}
		}
		return true
	default:
		return a == b
	}
}

func TestRESPDecoderServerError(t *testing.T) {
	_, err := decodeRESP(t, "-ERR nope\r\n", DefaultRESPLimits())
	if err == nil || err.Error() != "ERR nope" {
		t.Fatalf("read() error = %v, want ERR nope", err)
	}
	if !isRedisServerError(err) {
		t.Fatal("server error not recognised as redisServerError")
	}
}

func TestRESPDecoderRejectsMalformedAndOversizedReplies(t *testing.T) {
	limits := RESPLimits{MaxBulkBytes: 1024, MaxArrayLen: 16, MaxNestingDepth: 4, MaxLineBytes: 64}
	deep := strings.Repeat("*1\r\n", 8) + "+x\r\n"
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{"negative bulk other than -1", "$-2\r\n", "invalid RESP bulk length"},
		{"oversized bulk", "$2147483647\r\n", "exceeds limit"},
		{"negative array other than -1", "*-2\r\n", "invalid RESP array length"},
		{"oversized array", "*100000\r\n", "exceeds limit"},
		{"too deep", deep, "nesting depth exceeds limit"},
		{"line too long", "$" + strings.Repeat("9", 100) + "\r\n", "line exceeds limit"},
		{"bulk missing crlf", "$3\r\nabcXX", "missing CRLF"},
		{"unknown type", "?1\r\n", "unknown RESP type"},
		{"bad integer", ":abc\r\n", "invalid RESP integer"},
		{"bad terminator", "+OK\n", "malformed line terminator"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			_, err := decodeRESP(t, tt.raw, limits)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("read() error = %v, want %q", err, tt.wantErr)
			}
			if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
				t.Fatalf("rejected reply took %v", elapsed)
			}
		})
	}
}

func TestRESPDecoderOversizedBulkDoesNotAllocate(t *testing.T) {
	// A server asking for a 2 GiB bulk must fail on the length header without
	// allocating the buffer.
	limits := RESPLimits{MaxBulkBytes: 1024, MaxArrayLen: 16, MaxNestingDepth: 4, MaxLineBytes: 64}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := decodeRESP(t, "$2147483647\r\n", limits)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("read() succeeded for oversized bulk length")
	}
	if after.TotalAlloc-before.TotalAlloc > 1<<20 {
		t.Fatalf("rejected bulk allocated %d bytes", after.TotalAlloc-before.TotalAlloc)
	}
}

type countingConn struct {
	data  []byte
	reads int
}

func (c *countingConn) Read(p []byte) (int, error) {
	if len(c.data) == 0 {
		return 0, io.EOF
	}
	c.reads++
	n := copy(p, c.data)
	c.data = c.data[n:]
	return n, nil
}

func (c *countingConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *countingConn) Close() error                     { return nil }
func (c *countingConn) LocalAddr() net.Addr              { return nil }
func (c *countingConn) RemoteAddr() net.Addr             { return nil }
func (c *countingConn) SetDeadline(time.Time) error      { return nil }
func (c *countingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *countingConn) SetWriteDeadline(time.Time) error { return nil }

func TestRESPDecoderUsesBufferedReads(t *testing.T) {
	payload := strings.Repeat("x", 4096)
	raw := "$" + "4096\r\n" + payload + "\r\n"
	conn := &countingConn{data: []byte(raw)}
	dec := newRESPDecoder(bufio.NewReaderSize(conn, 512), DefaultRESPLimits())
	got, err := dec.read()
	if err != nil {
		t.Fatal(err)
	}
	if got != payload {
		t.Fatalf("bulk length = %d, want %d", len(got.(string)), len(payload))
	}
	if conn.reads > 4 {
		t.Fatalf("buffered decoder used %d reads for %d bytes", conn.reads, len(raw))
	}
}

func TestRESPDecoderPipelineMultipleReplies(t *testing.T) {
	raw := "+OK\r\n:1\r\n$3\r\nfoo\r\n-ERR bad\r\n"
	dec := newRESPDecoder(bufio.NewReader(strings.NewReader(raw)), DefaultRESPLimits())
	for i, want := range []any{"OK", int64(1), "foo"} {
		got, err := dec.read()
		if err != nil {
			t.Fatalf("reply %d: %v", i, err)
		}
		if got != want {
			t.Fatalf("reply %d = %#v, want %#v", i, got, want)
		}
	}
	if _, err := dec.read(); !isRedisServerError(err) {
		t.Fatalf("reply 3 error = %v, want server error", err)
	}
}

func FuzzRESPDecoder(f *testing.F) {
	for _, seed := range []string{
		"+OK\r\n",
		"-ERR nope\r\n",
		":-12\r\n",
		"$5\r\nhello\r\n",
		"$-1\r\n",
		"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n",
		"*-1\r\n",
		"$2147483647\r\n",
		"$-2\r\n",
		"*99999999\r\n",
		strings.Repeat("*1\r\n", 64) + "+x\r\n",
		"$3\r\nabc",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		limits := RESPLimits{MaxBulkBytes: 1 << 16, MaxArrayLen: 1024, MaxNestingDepth: 16, MaxLineBytes: 1024}
		dec := newRESPDecoder(bufio.NewReaderSize(bytes.NewReader(data), 256), limits)
		_, _ = dec.read()
	})
}

func BenchmarkRESPDecoderRead(b *testing.B) {
	raw := []byte("*3\r\n$3\r\nSET\r\n$7\r\nprism:k\r\n$23\r\n0000001000-0000001-0000\r\n")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		br := bufio.NewReaderSize(bytes.NewReader(raw), 512)
		dec := newRESPDecoder(br, DefaultRESPLimits())
		if _, err := dec.read(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRESPDecoderReadsPerCommand(b *testing.B) {
	raw := []byte("$23\r\n0000001000-0000001-0000\r\n")
	conn := &countingConn{data: append([]byte(nil), raw...)}
	br := bufio.NewReaderSize(conn, 512)
	dec := newRESPDecoder(br, DefaultRESPLimits())
	reads := 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(conn.data) == 0 {
			conn.data = append(conn.data[:0], raw...)
			conn.reads = 0
		}
		if _, err := dec.read(); err != nil {
			b.Fatal(err)
		}
	}
	reads = conn.reads
	b.ReportMetric(float64(reads)/float64(b.N), "reads/op")
}
