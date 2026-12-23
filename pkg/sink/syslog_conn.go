package sink

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Defaults for syslog connections (#540).
const (
	// DefaultSyslogDialTimeout bounds connecting, including a TLS handshake.
	DefaultSyslogDialTimeout = 5 * time.Second
	// DefaultSyslogWriteTimeout bounds a single message write, so a stalled
	// collector cannot block Emit, which holds the sink's lock.
	DefaultSyslogWriteTimeout = 5 * time.Second
	// DefaultSyslogKeepAlive is the TCP keepalive period.
	DefaultSyslogKeepAlive = 30 * time.Second
	// DefaultSyslogMinBackoff is the first wait before redialling after a
	// failed reconnect.
	DefaultSyslogMinBackoff = 100 * time.Millisecond
	// DefaultSyslogMaxBackoff caps the wait between reconnect attempts.
	DefaultSyslogMaxBackoff = 30 * time.Second
)

// SyslogFraming selects how messages are delimited on a stream transport
// (tcp, tcp+tls, unix). Datagram transports (udp, unixgram) carry one message
// per datagram and ignore it.
type SyslogFraming string

const (
	// SyslogFramingNewline sends each message as it is. RFC 5424 messages
	// from this package end in "\n", which is RFC 6587 non-transparent
	// framing. The default for tcp and unix.
	SyslogFramingNewline SyslogFraming = "newline"
	// SyslogFramingOctetCounting sends "MSG-LEN SP MSG" (RFC 6587 §3.4.1),
	// without the trailing newline. RFC 5425 requires it over TLS, so it is
	// the default for tcp+tls.
	SyslogFramingOctetCounting SyslogFraming = "octet-counting"
)

// SyslogDialOptions configures DialSyslogWriter. The zero value uses the
// defaults above.
type SyslogDialOptions struct {
	// DialTimeout bounds each connection attempt, TLS handshake included.
	DialTimeout time.Duration
	// WriteTimeout is the write deadline set before every message.
	WriteTimeout time.Duration
	// KeepAlive is the TCP keepalive period. Negative disables keepalives.
	KeepAlive time.Duration
	// MinBackoff and MaxBackoff bound the wait between reconnect attempts
	// after a redial has failed.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// Framing selects stream framing. Empty means octet-counting for tcp+tls
	// and newline otherwise.
	Framing SyslogFraming
	// TLSConfig is used for tcp+tls. Nil means the system roots, TLS 1.2 or
	// later, and the address's host as the server name.
	TLSConfig *tls.Config
}

func (o SyslogDialOptions) withDefaults() SyslogDialOptions {
	if o.DialTimeout <= 0 {
		o.DialTimeout = DefaultSyslogDialTimeout
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = DefaultSyslogWriteTimeout
	}
	if o.KeepAlive == 0 {
		o.KeepAlive = DefaultSyslogKeepAlive
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = DefaultSyslogMinBackoff
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = DefaultSyslogMaxBackoff
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = o.MinBackoff
	}
	return o
}

// syslogEndpoint is a parsed syslog address.
type syslogEndpoint struct {
	address string // as given, for messages
	network string // tcp, udp, unix or unixgram
	target  string
	useTLS  bool
}

func (e syslogEndpoint) stream() bool { return e.network == "tcp" || e.network == "unix" }

func parseSyslogAddress(address string) (syslogEndpoint, error) {
	address = strings.TrimSpace(address)
	if address == "" {
		return syslogEndpoint{}, fmt.Errorf("syslog: address is required")
	}
	ep := syslogEndpoint{address: address, network: "unixgram", target: address}
	if before, after, ok := strings.Cut(address, "://"); ok {
		switch scheme := strings.ToLower(before); scheme {
		case "unixgram", "unix", "udp", "tcp":
			ep.network = scheme
		case "tcp+tls":
			ep.network = "tcp"
			ep.useTLS = true
		default:
			return syslogEndpoint{}, fmt.Errorf("syslog: unsupported scheme %q", before)
		}
		ep.target = after
	} else if !strings.HasPrefix(address, "/") {
		return syslogEndpoint{}, fmt.Errorf("syslog: %q needs a scheme such as udp:// or unixgram://", address)
	}
	if ep.target == "" {
		return syslogEndpoint{}, fmt.Errorf("syslog: address %q has no path or host", address)
	}
	return ep, nil
}

func dialSyslogEndpoint(ep syslogEndpoint, opts SyslogDialOptions) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), opts.DialTimeout)
	defer cancel()
	nd := &net.Dialer{Timeout: opts.DialTimeout, KeepAlive: opts.KeepAlive}
	if !ep.useTLS {
		return nd.DialContext(ctx, ep.network, ep.target)
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if opts.TLSConfig != nil {
		cfg = opts.TLSConfig.Clone()
	}
	if cfg.ServerName == "" {
		if host, _, err := net.SplitHostPort(ep.target); err == nil {
			cfg.ServerName = host
		}
	}
	td := &tls.Dialer{NetDialer: nd, Config: cfg}
	return td.DialContext(ctx, ep.network, ep.target)
}

// SyslogWriter is an io.WriteCloser to a syslog endpoint that survives a
// collector restart (#540). Every message is written under a write deadline;
// when a write fails, the connection is closed and redialled at once and the
// message is retried on the new connection. If that redial fails, further
// writes fail fast until the next attempt is due, backing off from
// MinBackoff to MaxBackoff, so a dead collector costs each record one quick
// error rather than a dial timeout.
//
// Delivery is at most once per connection: a message that a peer accepted
// into its buffer just before a reset can still be lost, as with any plain
// TCP syslog transport, and a retried message can arrive twice when the
// first write was partial.
type SyslogWriter struct {
	ep      syslogEndpoint
	opts    SyslogDialOptions
	framing SyslogFraming

	mu       sync.Mutex
	conn     net.Conn
	backoff  time.Duration
	nextDial time.Time
	lastErr  error
	closed   bool
}

// DialSyslogWriter connects to a syslog endpoint and returns a writer that
// reconnects after failures. It accepts the same addresses as DialSyslog,
// plus tcp+tls://host:port for RFC 5425 syslog over TLS. The first connection
// is made here, so a wrong address fails at startup.
func DialSyslogWriter(address string, opts SyslogDialOptions) (*SyslogWriter, error) {
	ep, err := parseSyslogAddress(address)
	if err != nil {
		return nil, err
	}
	opts = opts.withDefaults()
	framing := opts.Framing
	switch framing {
	case "":
		framing = SyslogFramingNewline
		if ep.useTLS {
			framing = SyslogFramingOctetCounting
		}
	case SyslogFramingNewline, SyslogFramingOctetCounting:
	default:
		return nil, fmt.Errorf("syslog: unknown framing %q", opts.Framing)
	}
	conn, err := dialSyslogEndpoint(ep, opts)
	if err != nil {
		return nil, fmt.Errorf("syslog: connecting to %s: %w", address, err)
	}
	return &SyslogWriter{ep: ep, opts: opts, framing: framing, conn: conn}, nil
}

// Write sends p as one syslog message.
func (w *SyslogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, fmt.Errorf("syslog: write to %s after close: %w", w.ep.address, net.ErrClosed)
	}
	frame := w.frame(p)

	if w.conn != nil {
		err := w.writeFrame(frame)
		if err == nil {
			return len(p), nil
		}
		// The connection is broken or stalled: drop it and redial now.
		w.dropConn(err)
	} else if wait := time.Until(w.nextDial); wait > 0 {
		return 0, fmt.Errorf("syslog: %s unavailable, next reconnect in %s: %w",
			w.ep.address, wait.Round(time.Millisecond), w.lastErr)
	}

	conn, err := dialSyslogEndpoint(w.ep, w.opts)
	if err != nil {
		w.scheduleRedial(err)
		return 0, fmt.Errorf("syslog: reconnecting to %s: %w", w.ep.address, err)
	}
	w.conn = conn
	if err := w.writeFrame(frame); err != nil {
		w.dropConn(err)
		w.scheduleRedial(err)
		return 0, fmt.Errorf("syslog: writing to %s after reconnect: %w", w.ep.address, err)
	}
	w.backoff = 0
	w.nextDial = time.Time{}
	w.lastErr = nil
	return len(p), nil
}

// Close closes the current connection. It is safe to call more than once.
func (w *SyslogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.conn == nil {
		return nil
	}
	err := w.conn.Close()
	w.conn = nil
	return err
}

func (w *SyslogWriter) frame(p []byte) []byte {
	if w.framing != SyslogFramingOctetCounting || !w.ep.stream() {
		return p
	}
	msg := p
	if n := len(msg); n > 0 && msg[n-1] == '\n' {
		msg = msg[:n-1]
	}
	out := make([]byte, 0, len(msg)+8)
	out = strconv.AppendInt(out, int64(len(msg)), 10)
	out = append(out, ' ')
	return append(out, msg...)
}

func (w *SyslogWriter) writeFrame(frame []byte) error {
	if err := w.conn.SetWriteDeadline(time.Now().Add(w.opts.WriteTimeout)); err != nil {
		return err
	}
	n, err := w.conn.Write(frame)
	if err == nil && n < len(frame) {
		err = io.ErrShortWrite
	}
	return err
}

func (w *SyslogWriter) dropConn(cause error) {
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
	}
	w.lastErr = cause
}

func (w *SyslogWriter) scheduleRedial(cause error) {
	switch {
	case w.backoff == 0:
		w.backoff = w.opts.MinBackoff
	case w.backoff < w.opts.MaxBackoff:
		w.backoff = min(w.backoff*2, w.opts.MaxBackoff)
	}
	w.nextDial = time.Now().Add(w.backoff)
	w.lastErr = cause
}
