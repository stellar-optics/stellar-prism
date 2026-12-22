package sink

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"hash/fnv"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

const defaultRedisStreamTimeout = 10 * time.Second

// RedisStreamOptions configures a RedisStreamSink.
type RedisStreamOptions struct {
	// URL is the Redis connection URL (redis:// or rediss://), sharing the
	// same auth, database, and TLS conventions as the state client.
	URL string
	// Client overrides the RESP pipeline client when set (used by tests).
	Client state.RedisPipelineClient
	// Stream is the Redis Stream key, e.g. "prism:events". Required.
	Stream string
	// MaxLen caps the stream with XADD MAXLEN ~ <MaxLen>. Zero disables trimming.
	MaxLen int64
	// AutoID uses "*" instead of idempotent IDs derived from each record's ID.
	AutoID bool
	// Decode enables lens decoding of XDR payloads.
	Decode bool
	// TLSCAFile, TLSCertFile, TLSKeyFile, and TLSInsecureSkipVerify configure
	// optional custom CA / mTLS when connecting over rediss://.
	TLSCAFile             string
	TLSCertFile           string
	TLSKeyFile            string
	TLSInsecureSkipVerify bool
	// Timeout bounds one pipelined XADD round trip. Zero defaults to 10s.
	Timeout time.Duration
}

// RedisStreamSink appends stream records to a Redis Stream using pipelined XADD
// commands with optional approximate MAXLEN trimming and idempotent record IDs.
type RedisStreamSink struct {
	client     state.RedisPipelineClient
	ownsClient bool
	stream     string
	maxLen     int64
	autoID     bool
	decode     bool
	timeout    time.Duration
}

var (
	_ stream.Sink      = (*RedisStreamSink)(nil)
	_ stream.BatchSink = (*RedisStreamSink)(nil)
)

// NewRedisStreamSink validates opts and constructs a RedisStreamSink.
func NewRedisStreamSink(opts RedisStreamOptions) (*RedisStreamSink, error) {
	streamKey := strings.TrimSpace(opts.Stream)
	if streamKey == "" {
		return nil, fmt.Errorf("redis stream: Stream is required")
	}
	if opts.MaxLen < 0 {
		return nil, fmt.Errorf("redis stream: MaxLen must not be negative")
	}
	if (opts.TLSCertFile != "") != (opts.TLSKeyFile != "") {
		return nil, fmt.Errorf("redis stream: TLSCertFile and TLSKeyFile must both be set")
	}

	client := opts.Client
	owns := false
	if client == nil {
		if strings.TrimSpace(opts.URL) == "" {
			return nil, fmt.Errorf("redis stream: URL or Client is required")
		}
		var tlsCfg *tls.Config
		if opts.TLSCAFile != "" || opts.TLSCertFile != "" || opts.TLSInsecureSkipVerify {
			tlsCfg = &tls.Config{
				MinVersion:         tls.VersionTLS12,
				InsecureSkipVerify: opts.TLSInsecureSkipVerify, //nolint:gosec // explicit operator opt-in
			}
			if opts.TLSCAFile != "" {
				caPEM, err := os.ReadFile(opts.TLSCAFile)
				if err != nil {
					return nil, fmt.Errorf("redis stream: reading CA file: %w", err)
				}
				pool := x509.NewCertPool()
				if !pool.AppendCertsFromPEM(caPEM) {
					return nil, fmt.Errorf("redis stream: no valid certificates in %s", opts.TLSCAFile)
				}
				tlsCfg.RootCAs = pool
			}
			if opts.TLSCertFile != "" {
				cert, err := tls.LoadX509KeyPair(opts.TLSCertFile, opts.TLSKeyFile)
				if err != nil {
					return nil, fmt.Errorf("redis stream: loading client keypair: %w", err)
				}
				tlsCfg.Certificates = []tls.Certificate{cert}
			}
		}
		rc, err := state.NewRedisClientWithTLS(opts.URL, tlsCfg)
		if err != nil {
			return nil, fmt.Errorf("redis stream: %w", err)
		}
		pc, ok := rc.(state.RedisPipelineClient)
		if !ok {
			_ = rc.Close()
			return nil, fmt.Errorf("redis stream: client does not support pipelining")
		}
		client = pc
		owns = true
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultRedisStreamTimeout
	}

	return &RedisStreamSink{
		client:     client,
		ownsClient: owns,
		stream:     streamKey,
		maxLen:     opts.MaxLen,
		autoID:     opts.AutoID,
		decode:     opts.Decode,
		timeout:    timeout,
	}, nil
}

// Emit implements stream.Sink by appending a single record.
func (s *RedisStreamSink) Emit(r stream.Record) error {
	return s.EmitBatch([]stream.Record{r})
}

// EmitBatch implements stream.BatchSink by pipelining XADD commands for all records.
func (s *RedisStreamSink) EmitBatch(records []stream.Record) error {
	if len(records) == 0 {
		return nil
	}

	cmds := make([][]string, 0, len(records))
	for _, r := range records {
		payload, err := EncodeRecord(r, s.decode)
		if err != nil {
			return fmt.Errorf("redis stream: encoding record %s: %w", r.ID, err)
		}

		entryID := "*"
		if !s.autoID {
			entryID = RedisStreamEntryID(r)
		}

		cmd := []string{"XADD", s.stream}
		if s.maxLen > 0 {
			cmd = append(cmd, "MAXLEN", "~", strconv.FormatInt(s.maxLen, 10))
		}
		cmd = append(cmd,
			entryID,
			"id", r.ID,
			"kind", string(r.Kind),
			"ledger", strconv.FormatUint(uint64(r.Sequence), 10),
			"payload", string(payload),
		)
		if r.Event != nil && r.Event.ContractID != "" {
			cmd = append(cmd, "contract_id", r.Event.ContractID)
		}
		if h := txHash(r); h != "" {
			cmd = append(cmd, "tx_hash", h)
		}
		cmds = append(cmds, cmd)
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	results, err := s.client.Pipeline(ctx, cmds)
	if err != nil {
		return fmt.Errorf("redis stream: XADD %d records to %s: %w", len(cmds), s.stream, err)
	}
	for i, res := range results {
		if rerr, ok := res.(error); ok && rerr != nil {
			if !s.autoID && isRedisDuplicateStreamIDError(rerr) {
				continue
			}
			return fmt.Errorf("redis stream: XADD record %s to %s: %w", records[i].ID, s.stream, rerr)
		}
	}
	return nil
}

// Flush implements stream.Sink.
func (*RedisStreamSink) Flush() error { return nil }

// Close closes the underlying Redis client when owned by the sink.
func (s *RedisStreamSink) Close() error {
	if s.ownsClient && s.client != nil {
		return s.client.Close()
	}
	return nil
}

// RedisStreamEntryID derives a deterministic, monotonically ordered Redis Stream
// ID (<ms>-<seq>) from r.Sequence and r.ID so replaying the same record is
// idempotent against Redis Streams.
func RedisStreamEntryID(r stream.Record) string {
	ms := uint64(r.Sequence)
	var seq uint64

	parts := strings.Split(r.ID, "-")
	if len(parts) >= 2 {
		var parsedAll = true
		for _, p := range parts[1:] {
			v, err := strconv.ParseUint(p, 10, 64)
			if err != nil {
				parsedAll = false
				break
			}
			seq = seq*1_000_000 + v
		}
		if !parsedAll {
			seq = fnv64a(r.ID)
		}
	} else if r.ID != "" {
		if v, err := strconv.ParseUint(r.ID, 10, 64); err == nil && ms == 0 {
			ms = v
		} else if len(parts) == 1 && ms == 0 {
			seq = fnv64a(r.ID)
		}
	}

	if ms == 0 && seq == 0 {
		seq = 1
	}
	return strconv.FormatUint(ms, 10) + "-" + strconv.FormatUint(seq, 10)
}

func fnv64a(s string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(s))
	return h.Sum64()
}

func isRedisDuplicateStreamIDError(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "equal or smaller than the target stream top item")
}
