package sink_test

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

// fastDial keeps reconnect tests quick.
var fastDial = sink.SyslogDialOptions{
	DialTimeout:  time.Second,
	WriteTimeout: time.Second,
	MinBackoff:   10 * time.Millisecond,
	MaxBackoff:   50 * time.Millisecond,
}

// lineServer accepts connections on ln and sends every line it reads to lines.
func lineServer(t *testing.T, ln net.Listener, lines chan<- string) {
	t.Helper()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				sc := bufio.NewScanner(c)
				for sc.Scan() {
					lines <- sc.Text()
				}
			}(conn)
		}
	}()
}

func receive(t *testing.T, lines <-chan string, within time.Duration) (string, bool) {
	t.Helper()
	select {
	case l := <-lines:
		return l, true
	case <-time.After(within):
		return "", false
	}
}

// Issue #540: after the collector restarts, the writer redials instead of
// failing every write until prism restarts.
func TestSyslogWriterReconnectsAfterCollectorRestart(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()

	// Track server-side connections so the "restart" can cut them.
	var mu sync.Mutex
	var serverConns []net.Conn
	first := make(chan string, 16)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			serverConns = append(serverConns, c)
			mu.Unlock()
			go func(c net.Conn) {
				sc := bufio.NewScanner(c)
				for sc.Scan() {
					first <- sc.Text()
				}
			}(c)
		}
	}()

	w, err := sink.DialSyslogWriter("tcp://"+addr, fastDial)
	if err != nil {
		t.Fatalf("DialSyslogWriter() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	if _, err := w.Write([]byte("before\n")); err != nil {
		t.Fatalf("Write(before) error = %v", err)
	}
	if got, ok := receive(t, first, 2*time.Second); !ok || got != "before" {
		t.Fatalf("first collector got %q, %v; want before", got, ok)
	}

	// Stop the collector: close the listener and every connection it holds.
	_ = ln.Close()
	mu.Lock()
	for _, c := range serverConns {
		_ = c.Close()
	}
	mu.Unlock()

	// Start a new collector on the same address.
	ln2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("cannot rebind %s for the restarted collector: %v", addr, err)
	}
	t.Cleanup(func() { _ = ln2.Close() })
	second := make(chan string, 64)
	lineServer(t, ln2, second)

	// The first write after a reset can still be accepted by the kernel and
	// lost; the write after that fails and must redial. Keep writing until
	// the restarted collector hears from us.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, _ = w.Write([]byte("after\n"))
		if got, ok := receive(t, second, 100*time.Millisecond); ok {
			if got != "after" {
				t.Fatalf("restarted collector got %q, want after", got)
			}
			return
		}
	}
	t.Fatal("the writer never reconnected to the restarted collector")
}

// Issue #540: a peer that stops reading cannot block Write past the write
// deadline. Each stalled write times out, and the writer moves to a new
// connection.
func TestSyslogWriterWriteDeadlineBoundsAStalledPeer(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	var accepted atomic.Int32
	var held sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			held.Lock()
			conns = append(conns, c) // never read from
			held.Unlock()
		}
	}()
	t.Cleanup(func() {
		held.Lock()
		defer held.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})

	opts := fastDial
	opts.WriteTimeout = 100 * time.Millisecond
	w, err := sink.DialSyslogWriter("tcp://"+ln.Addr().String(), opts)
	if err != nil {
		t.Fatalf("DialSyslogWriter() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	chunk := []byte(strings.Repeat("x", 256*1024) + "\n")
	start := time.Now()
	for i := 0; i < 400 && accepted.Load() < 2; i++ {
		began := time.Now()
		_, _ = w.Write(chunk)
		// One write may time out once on the stalled connection and once more
		// after reconnecting; anything near the old "forever" is a failure.
		if took := time.Since(began); took > 2*time.Second {
			t.Fatalf("Write blocked for %s with a 100ms write timeout", took)
		}
		if time.Since(start) > 20*time.Second {
			break
		}
	}
	if accepted.Load() < 2 {
		t.Fatalf("the stalled connection was never abandoned (connections = %d)", accepted.Load())
	}
}

func TestSyslogWriterOctetCounting(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	// RFC 6587 §3.4.1: MSG-LEN SP SYSLOG-MSG, with the trailing newline
	// dropped; "<14>1 hello there" is 17 bytes.
	const want = "17 <14>1 hello there"
	got := make(chan []byte, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, len(want))
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := io.ReadFull(c, buf); err == nil {
			got <- buf
		}
	}()

	opts := fastDial
	opts.Framing = sink.SyslogFramingOctetCounting
	w, err := sink.DialSyslogWriter("tcp://"+ln.Addr().String(), opts)
	if err != nil {
		t.Fatalf("DialSyslogWriter() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if _, err := w.Write([]byte("<14>1 hello there\n")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	select {
	case b := <-got:
		if string(b) != want {
			t.Fatalf("frame = %q, want %q", b, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no frame received")
	}
}

// Issue #540: tcp+tls:// speaks RFC 5425 syslog over TLS, octet-counted by
// default.
func TestSyslogWriterTLS(t *testing.T) {
	t.Parallel()

	certSrv := httptest.NewUnstartedServer(nil)
	certSrv.StartTLS()
	cert := certSrv.TLS.Certificates
	roots := x509.NewCertPool()
	roots.AddCert(certSrv.Certificate())
	certSrv.Close()

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: cert, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	want := "5 <14>1"
	got := make(chan string, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, len(want))
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.ReadFull(c, buf); err == nil {
			got <- string(buf)
		}
	}()

	opts := fastDial
	opts.TLSConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	w, err := sink.DialSyslogWriter("tcp+tls://"+ln.Addr().String(), opts)
	if err != nil {
		t.Fatalf("DialSyslogWriter(tcp+tls) error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if _, err := w.Write([]byte("<14>1\n")); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	select {
	case s := <-got:
		if s != want {
			t.Fatalf("TLS frame = %q, want %q", s, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no TLS frame received")
	}
}

func TestSyslogWriterBacksOffWhileCollectorIsDown(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			accepted <- c
		}
	}()

	opts := fastDial
	opts.MinBackoff = time.Minute
	opts.MaxBackoff = time.Minute
	w, err := sink.DialSyslogWriter("tcp://"+ln.Addr().String(), opts)
	if err != nil {
		t.Fatalf("DialSyslogWriter() error = %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Take the collector down for good, once it has accepted our connection
	// (closing the listener first could drop it from the backlog unaccepted).
	select {
	case c := <-accepted:
		_ = ln.Close()
		_ = c.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("collector never accepted")
	}

	// Writes fail once the reset is noticed and the redial is refused...
	var lastErr error
	for i := 0; i < 20 && lastErr == nil; i++ {
		_, lastErr = w.Write([]byte("lost\n"))
		time.Sleep(10 * time.Millisecond)
	}
	if lastErr == nil {
		t.Fatal("writes kept succeeding after the collector went away")
	}
	// ...and while the backoff runs, later writes fail fast without dialling.
	_, err = w.Write([]byte("lost\n"))
	if err == nil || !strings.Contains(err.Error(), "next reconnect") {
		t.Fatalf("Write during backoff error = %v, want a fast 'next reconnect' error", err)
	}
}

func TestSyslogWriterValidationAndClose(t *testing.T) {
	t.Parallel()

	for _, address := range []string{"", "http://example.com", "example.com:514", "unixgram://", "tcp+tls://"} {
		if _, err := sink.DialSyslogWriter(address, sink.SyslogDialOptions{}); err == nil {
			t.Errorf("DialSyslogWriter(%q) error = nil, want a validation failure", address)
		}
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	lineServer(t, ln, make(chan string, 4))

	if _, err := sink.DialSyslogWriter("tcp://"+ln.Addr().String(), sink.SyslogDialOptions{Framing: "bogus"}); err == nil {
		t.Error("unknown framing accepted")
	}
	w, err := sink.DialSyslogWriter("tcp://"+ln.Addr().String(), fastDial)
	if err != nil {
		t.Fatalf("DialSyslogWriter() error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	if _, err := w.Write([]byte("x\n")); err == nil {
		t.Fatal("Write after Close succeeded")
	}
}
