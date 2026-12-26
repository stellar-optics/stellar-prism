package sink

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// Defaults for the ClickHouse sink.
const (
	// DefaultClickHouseBatchSize is the number of records buffered before a bulk insert.
	DefaultClickHouseBatchSize = 5000
	// DefaultClickHouseFlushInterval bounds how long a partial batch waits.
	DefaultClickHouseFlushInterval = 2 * time.Second
	// DefaultClickHouseFlushTimeout bounds a single insert operation.
	DefaultClickHouseFlushTimeout = 30 * time.Second
	// DefaultClickHouseDatabase is the default ClickHouse database.
	DefaultClickHouseDatabase = "default"
	// DefaultClickHouseUser is the default ClickHouse user.
	DefaultClickHouseUser = "default"
	// DefaultClickHousePort is the native TCP protocol port.
	DefaultClickHousePort = "9000"
)

// ErrClickHouseClosed is returned by Emit once the sink has been closed.
var ErrClickHouseClosed = errors.New("clickhouse: sink is closed")

// ClickHouseClient is the database client interface used by ClickHouseSink.
// Keeping it an interface allows unit and integration testing with a mock client.
type ClickHouseClient interface {
	Exec(ctx context.Context, query string) error
	Insert(ctx context.Context, table string, columns []string, rows [][]any) error
	Close() error
}

// ClickHouseConfig configures a ClickHouse native sink.
type ClickHouseConfig struct {
	// Addr is the host:port of the ClickHouse native TCP interface (port 9000).
	Addr string
	// Database is the database name (default: default).
	Database string
	// User is the username (default: default).
	User string
	// Password is the password for authentication.
	Password string
	// BatchSize is how many records are buffered before flushing (default: 5000).
	BatchSize int
	// FlushInterval bounds how long a partial batch waits before background flush.
	FlushInterval time.Duration
	// FlushTimeout bounds a single insert operation.
	FlushTimeout time.Duration
	// OnDrop observes a record whose kind has no table in this sink. It is
	// optional; the sink logs and counts every dropped record either way.
	OnDrop func(stream.Kind)
	// TLS enables TLS for the native TCP connection. An Addr prefixed with
	// tls:// or clickhouses:// enables it too and the scheme is stripped.
	TLS bool
	// TLSCAFile is an optional PEM CA bundle used to verify the server.
	TLSCAFile string
	// TLSCertFile and TLSKeyFile enable optional mTLS client authentication.
	TLSCertFile string
	TLSKeyFile  string
	// TLSServerName overrides the SNI/verification host name (defaults to the
	// host in Addr).
	TLSServerName string
	// TLSInsecureSkipVerify disables certificate verification. Intended for
	// local testing only.
	TLSInsecureSkipVerify bool
}

var clickHouseIdentifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// quoteClickHouseIdentifier validates name and quotes it with backticks so a
// typo or hostile value cannot alter a DDL/DML statement.
func quoteClickHouseIdentifier(name string) (string, error) {
	if !clickHouseIdentifierPattern.MatchString(name) {
		return "", fmt.Errorf("clickhouse: invalid identifier %q (want letters, digits and underscores, starting with a letter or underscore)", name)
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`", nil
}

func (c ClickHouseConfig) withDefaults() ClickHouseConfig {
	for _, scheme := range []string{"tls://", "clickhouses://"} {
		if strings.HasPrefix(c.Addr, scheme) {
			c.Addr = strings.TrimPrefix(c.Addr, scheme)
			c.TLS = true
		}
	}
	if c.Database == "" {
		c.Database = DefaultClickHouseDatabase
	}
	if c.User == "" {
		c.User = DefaultClickHouseUser
	}
	if c.BatchSize <= 0 {
		c.BatchSize = DefaultClickHouseBatchSize
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultClickHouseFlushInterval
	}
	if c.FlushTimeout <= 0 {
		c.FlushTimeout = DefaultClickHouseFlushTimeout
	}
	return c
}

func (c ClickHouseConfig) validate() error {
	if strings.TrimSpace(c.Addr) == "" {
		return fmt.Errorf("clickhouse: address is required (--clickhouse-addr)")
	}
	if c.BatchSize < 0 {
		return fmt.Errorf("clickhouse: batch size must not be negative, got %d", c.BatchSize)
	}
	if _, err := quoteClickHouseIdentifier(c.Database); err != nil {
		return err
	}
	if (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return fmt.Errorf("clickhouse: both TLS client certificate and key files must be provided for mTLS")
	}
	return nil
}

// ClickHouseSink buffers events and transactions and inserts them into ClickHouse
// tables in bulk.
type ClickHouseSink struct {
	client ClickHouseClient
	cfg    ClickHouseConfig

	mu         sync.Mutex
	eventsBuf  [][]any
	txBuf      [][]any
	ledgerBuf  [][]any
	opBuf      [][]any
	closed     bool
	pendingErr error
	written    int64
	flushes    int
	dropped    int64

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// NewClickHouse connects to the ClickHouse native TCP port and returns a ClickHouseSink.
func NewClickHouse(ctx context.Context, cfg ClickHouseConfig) (*ClickHouseSink, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	client, err := dialNativeTCP(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: connecting to %s: %w", cfg.Addr, err)
	}
	return newClickHouseWithClient(ctx, client, cfg)
}

// NewClickHouseWithClient creates a ClickHouseSink using the provided ClickHouseClient.
func NewClickHouseWithClient(ctx context.Context, client ClickHouseClient, cfg ClickHouseConfig) (*ClickHouseSink, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return newClickHouseWithClient(ctx, client, cfg)
}

func newClickHouseWithClient(ctx context.Context, client ClickHouseClient, cfg ClickHouseConfig) (*ClickHouseSink, error) {
	if client == nil {
		return nil, fmt.Errorf("clickhouse: client is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if err := ensureClickHouseSchema(ctx, client, cfg.Database); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("clickhouse: initializing schema: %w", err)
	}

	s := &ClickHouseSink{
		client: client,
		cfg:    cfg,
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	go s.run()
	return s, nil
}

// ensureClickHouseSchema automatically creates the tables the sink stores:
// stellar_events, stellar_transactions, stellar_ledgers and stellar_operations.
func ensureClickHouseSchema(ctx context.Context, client ClickHouseClient, db string) error {
	if _, err := quoteClickHouseIdentifier(db); err != nil {
		return err
	}
	stmts := []struct {
		name string
		sql  string
	}{
		{"stellar_events", `CREATE TABLE IF NOT EXISTS %s (
	id String,
	timestamp DateTime64(3, 'UTC'),
	ledger UInt32,
	contract_id String,
	tx_hash String,
	op_index UInt32,
	event_index UInt32,
	topics Array(String),
	data String
) ENGINE = ReplacingMergeTree()
ORDER BY (ledger, contract_id, timestamp)`},
		{"stellar_transactions", `CREATE TABLE IF NOT EXISTS %s (
	timestamp DateTime64(3, 'UTC'),
	ledger UInt32,
	tx_hash String,
	status String,
	successful UInt8,
	fee UInt64,
	ops_count UInt32,
	fee_bump UInt8,
	source_account String
) ENGINE = MergeTree()
ORDER BY (ledger, tx_hash, timestamp)`},
		{"stellar_ledgers", `CREATE TABLE IF NOT EXISTS %s (
	timestamp DateTime64(3, 'UTC'),
	ledger UInt32,
	hash String,
	header_xdr String
) ENGINE = ReplacingMergeTree()
ORDER BY (ledger, timestamp)`},
		{"stellar_operations", `CREATE TABLE IF NOT EXISTS %s (
	timestamp DateTime64(3, 'UTC'),
	ledger UInt32,
	tx_hash String,
	op_index UInt32,
	type String,
	source_account String,
	result_code String,
	parameters_xdr String,
	result_xdr String
) ENGINE = MergeTree()
ORDER BY (ledger, tx_hash, op_index, timestamp)`},
	}
	for _, stmt := range stmts {
		table, err := clickHouseTableName(db, stmt.name)
		if err != nil {
			return err
		}
		if err := client.Exec(ctx, fmt.Sprintf(stmt.sql, table)); err != nil {
			return fmt.Errorf("creating %s table: %w", stmt.name, err)
		}
	}
	return nil
}

// transactionMetrics decodes the envelope and result so the stored row carries
// the actual charged fee and operation count. A fee-bump transaction records
// the inner transaction's operations and source account; fee_bump marks the
// wrapper separately.
func transactionMetrics(tx *stream.Transaction) (fee uint64, opsCount uint32, feeBump, successful uint8, sourceAccount string) {
	if tx.Successful {
		successful = 1
	}
	if tx.ResultXDR != "" {
		var result xdr.TransactionResult
		if err := xdr.SafeUnmarshalBase64(tx.ResultXDR, &result); err == nil && result.FeeCharged > 0 {
			fee = uint64(result.FeeCharged)
		}
	}
	if tx.EnvelopeXDR == "" {
		return fee, opsCount, feeBump, successful, sourceAccount
	}
	var env xdr.TransactionEnvelope
	if err := xdr.SafeUnmarshalBase64(tx.EnvelopeXDR, &env); err != nil {
		return fee, opsCount, feeBump, successful, sourceAccount
	}
	switch env.Type {
	case xdr.EnvelopeTypeEnvelopeTypeTx:
		if env.V1 != nil {
			opsCount = uint32(len(env.V1.Tx.Operations))
			sourceAccount = env.V1.Tx.SourceAccount.ToAccountId().Address()
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxV0:
		if env.V0 != nil {
			opsCount = uint32(len(env.V0.Tx.Operations))
			sourceAccount = env.SourceAccount().ToAccountId().Address()
		}
	case xdr.EnvelopeTypeEnvelopeTypeTxFeeBump:
		feeBump = 1
		if env.FeeBump != nil && env.FeeBump.Tx.InnerTx.V1 != nil {
			inner := env.FeeBump.Tx.InnerTx.V1.Tx
			opsCount = uint32(len(inner.Operations))
			sourceAccount = inner.SourceAccount.ToAccountId().Address()
		}
	}
	return fee, opsCount, feeBump, successful, sourceAccount
}

// Emit stages a record for bulk insert.
func (s *ClickHouseSink) Emit(r stream.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClickHouseClosed
	}
	if s.pendingErr != nil {
		err := s.pendingErr
		s.pendingErr = nil
		return err
	}

	recordTime := r.Time
	if recordTime.IsZero() {
		recordTime = time.Now()
	}

	switch r.Kind {
	case stream.KindEvent:
		if r.Event != nil {
			topics := r.Event.TopicXDR
			if topics == nil {
				topics = []string{}
			}
			row := []any{
				r.ID,
				recordTime.UTC(),
				r.Sequence,
				r.Event.ContractID,
				r.Event.TxHash,
				r.Event.OpIndex,
				r.Event.EventIndex,
				topics,
				r.Event.ValueXDR,
			}
			s.eventsBuf = append(s.eventsBuf, row)
		}
	case stream.KindTransaction:
		if r.Transaction != nil {
			status := "SUCCESS"
			if !r.Transaction.Successful {
				status = "FAILED"
			}
			fee, opsCount, feeBump, successful, sourceAccount := transactionMetrics(r.Transaction)
			row := []any{
				recordTime.UTC(),
				r.Sequence,
				r.Transaction.Hash,
				status,
				successful,
				fee,
				opsCount,
				feeBump,
				sourceAccount,
			}
			s.txBuf = append(s.txBuf, row)
		}
	case stream.KindLedger:
		if r.Close != nil {
			s.ledgerBuf = append(s.ledgerBuf, []any{
				recordTime.UTC(),
				r.Sequence,
				r.Close.Hash,
				r.Close.HeaderXDR,
			})
		}
	case stream.KindOperation:
		if r.Operation != nil {
			txHash := r.Operation.TransactionHash
			if txHash == "" && r.Transaction != nil {
				txHash = r.Transaction.Hash
			}
			s.opBuf = append(s.opBuf, []any{
				recordTime.UTC(),
				r.Sequence,
				txHash,
				r.Operation.Index,
				r.Operation.Type,
				r.Operation.SourceAccount,
				r.Operation.ResultCode,
				r.Operation.ParametersXDR,
				r.Operation.ResultXDR,
			})
		}
	default:
		s.dropped++
		log.Printf("clickhouse: dropping unsupported record kind %q (record %s)", r.Kind, r.ID)
		if s.cfg.OnDrop != nil {
			s.cfg.OnDrop(r.Kind)
		}
	}

	if len(s.eventsBuf)+len(s.txBuf)+len(s.ledgerBuf)+len(s.opBuf) >= s.cfg.BatchSize {
		return s.flushLocked(context.Background())
	}
	return nil
}

// Flush writes any buffered records to ClickHouse immediately.
func (s *ClickHouseSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	err := s.flushLocked(context.Background())
	if err == nil {
		s.pendingErr = nil
	}
	return err
}

// Close flushes remaining buffered records, stops the background timer, and closes the client.
func (s *ClickHouseSink) Close() error {
	s.closeOnce.Do(func() {
		close(s.stop)
		<-s.done

		s.mu.Lock()
		s.closed = true
		err := s.flushLocked(context.Background())
		s.mu.Unlock()

		s.closeErr = errors.Join(err, s.client.Close())
	})
	return s.closeErr
}

// Written returns the total number of records successfully written.
func (s *ClickHouseSink) Written() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written
}

// Flushes returns how many batch flushes have occurred.
func (s *ClickHouseSink) Flushes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushes
}

// Dropped returns how many records of unsupported kinds were discarded.
func (s *ClickHouseSink) Dropped() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dropped
}

func (s *ClickHouseSink) run() {
	defer close(s.done)

	ticker := time.NewTicker(s.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.mu.Lock()
			if err := s.flushLocked(context.Background()); err != nil && s.pendingErr == nil {
				s.pendingErr = err
			}
			s.mu.Unlock()
		}
	}
}

func (s *ClickHouseSink) flushLocked(ctx context.Context) error {
	if len(s.eventsBuf) == 0 && len(s.txBuf) == 0 && len(s.ledgerBuf) == 0 && len(s.opBuf) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, s.cfg.FlushTimeout)
	defer cancel()

	var errs []error
	var inserted int64

	flush := func(name string, cols []string, buf *[][]any) {
		if len(*buf) == 0 {
			return
		}
		table, err := clickHouseTableName(s.cfg.Database, name)
		if err != nil {
			errs = append(errs, err)
			return
		}
		if err := s.client.Insert(ctx, table, cols, *buf); err != nil {
			errs = append(errs, fmt.Errorf("bulk insert %s (%d rows): %w", name, len(*buf), err))
			return
		}
		inserted += int64(len(*buf))
		*buf = nil
	}
	flush("stellar_events", []string{"id", "timestamp", "ledger", "contract_id", "tx_hash", "op_index", "event_index", "topics", "data"}, &s.eventsBuf)
	flush("stellar_transactions", []string{"timestamp", "ledger", "tx_hash", "status", "successful", "fee", "ops_count", "fee_bump", "source_account"}, &s.txBuf)
	flush("stellar_ledgers", []string{"timestamp", "ledger", "hash", "header_xdr"}, &s.ledgerBuf)
	flush("stellar_operations", []string{"timestamp", "ledger", "tx_hash", "op_index", "type", "source_account", "result_code", "parameters_xdr", "result_xdr"}, &s.opBuf)

	s.written += inserted
	if inserted > 0 {
		s.flushes++
	}

	return errors.Join(errs...)
}

// --- Native TCP Client implementation ---

const (
	clientHelloPacket = 0
	clientQueryPacket = 1
	clientDataPacket  = 2
	clientPingPacket  = 4

	serverHelloPacket     = 0
	serverDataPacket      = 1
	serverExceptionPacket = 2
	serverProgressPacket  = 3
	serverPongPacket      = 4
	serverEndOfStream     = 5

	clientVersionMajor = 23
	clientVersionMinor = 8
	clientVersionPatch = 1
	clientTCPProtocol  = 54460
)

type nativeTCPClient struct {
	conn net.Conn
	rw   *bufio.ReadWriter
	cfg  ClickHouseConfig
	mu   sync.Mutex
}

// clickHouseTableName returns the quoted database.table name used by the sink.
func clickHouseTableName(db, table string) (string, error) {
	qdb, err := quoteClickHouseIdentifier(db)
	if err != nil {
		return "", err
	}
	qtable, err := quoteClickHouseIdentifier(table)
	if err != nil {
		return "", err
	}
	return qdb + "." + qtable, nil
}

// buildTLSConfig builds the client TLS configuration from the ClickHouse config.
func buildTLSConfig(cfg ClickHouseConfig, host string) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         cfg.TLSServerName,
		InsecureSkipVerify: cfg.TLSInsecureSkipVerify, //nolint:gosec // explicit local-testing option
	}
	if tlsCfg.ServerName == "" {
		tlsCfg.ServerName = host
	}
	if cfg.TLSCAFile != "" {
		pemBytes, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: read TLS CA file %s: %w", cfg.TLSCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("clickhouse: TLS CA file %s contains no valid certificates", cfg.TLSCAFile)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.TLSCertFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("clickhouse: load TLS client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func dialNativeTCP(ctx context.Context, cfg ClickHouseConfig) (*nativeTCPClient, error) {
	d := net.Dialer{Timeout: 10 * time.Second}
	addr := cfg.Addr
	if cfg.TLS {
		// tls.DialWithDialer needs host:port; the native default port is 9000,
		// Cloud's TLS port is usually 9440, so pass it explicitly as required.
		if _, _, err := net.SplitHostPort(addr); err != nil {
			addr = net.JoinHostPort(addr, DefaultClickHousePort)
		}
		host, _, _ := net.SplitHostPort(addr)
		tlsCfg, err := buildTLSConfig(cfg, host)
		if err != nil {
			return nil, err
		}
		rawConn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		conn := tls.Client(rawConn, tlsCfg)
		handshakeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := conn.HandshakeContext(handshakeCtx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("TLS handshake: %w", err)
		}
		client := &nativeTCPClient{
			conn: conn,
			rw:   bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn)),
			cfg:  cfg,
		}
		if err := client.handshake(ctx); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("handshake failed: %w", err)
		}
		return client, nil
	}
	if !strings.Contains(addr, ":") {
		addr = net.JoinHostPort(addr, DefaultClickHousePort)
	}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	client := &nativeTCPClient{
		conn: conn,
		rw:   bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn)),
		cfg:  cfg,
	}

	if err := client.handshake(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("handshake failed: %w", err)
	}
	return client, nil
}

func (c *nativeTCPClient) handshake(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// ClientHello packet:
	// packet_type (varint 0)
	// client_name (string "prism")
	// client_version_major (varint)
	// client_version_minor (varint)
	// client_protocol_version (varint)
	// database (string)
	// user (string)
	// password (string)
	if err := writeVarUint(c.rw, clientHelloPacket); err != nil {
		return err
	}
	if err := writeString(c.rw, "prism"); err != nil {
		return err
	}
	if err := writeVarUint(c.rw, clientVersionMajor); err != nil {
		return err
	}
	if err := writeVarUint(c.rw, clientVersionMinor); err != nil {
		return err
	}
	if err := writeVarUint(c.rw, clientTCPProtocol); err != nil {
		return err
	}
	if err := writeString(c.rw, c.cfg.Database); err != nil {
		return err
	}
	if err := writeString(c.rw, c.cfg.User); err != nil {
		return err
	}
	if err := writeString(c.rw, c.cfg.Password); err != nil {
		return err
	}
	if err := c.rw.Flush(); err != nil {
		return err
	}

	// Read Server response
	packetType, err := readVarUint(c.rw)
	if err != nil {
		return err
	}
	if packetType == serverExceptionPacket {
		return c.readException()
	}
	if packetType != serverHelloPacket {
		return fmt.Errorf("unexpected handshake packet type: %d", packetType)
	}

	// Consume ServerHello fields; errors are non-fatal since the handshake
	// packet has already been validated by the type check above.
	if _, err = readString(c.rw); err != nil { // server_name
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readVarUint(c.rw); err != nil { // major
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readVarUint(c.rw); err != nil { // minor
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readVarUint(c.rw); err != nil { // protocol version
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readString(c.rw); err != nil { // timezone
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readString(c.rw); err != nil { // display_name
		return fmt.Errorf("reading server hello: %w", err)
	}
	if _, err = readVarUint(c.rw); err != nil { // patch version
		return fmt.Errorf("reading server hello: %w", err)
	}

	return nil
}

func (c *nativeTCPClient) Exec(ctx context.Context, query string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.sendQuery(query); err != nil {
		return err
	}
	return c.drainServerResponse()
}

func (c *nativeTCPClient) Insert(ctx context.Context, table string, columns []string, rows [][]any) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(rows) == 0 {
		return nil
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "INSERT INTO %s (%s) VALUES ", table, strings.Join(columns, ", "))
	for i, row := range rows {
		if i > 0 {
			sb.WriteString(", ")
		}
		sb.WriteString("(")
		for j, val := range row {
			if j > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString(formatClickHouseValue(val))
		}
		sb.WriteString(")")
	}

	if err := c.sendQuery(sb.String()); err != nil {
		return err
	}
	return c.drainServerResponse()
}

func (c *nativeTCPClient) sendQuery(query string) error {
	if err := writeVarUint(c.rw, clientQueryPacket); err != nil {
		return err
	}
	if err := writeString(c.rw, ""); err != nil { // query_id
		return err
	}
	// Client info (empty stage / settings)
	if err := writeVarUint(c.rw, 1); err != nil { // initial query
		return err
	}
	if err := writeString(c.rw, ""); err != nil { // initial user
		return err
	}
	if err := writeString(c.rw, ""); err != nil { // initial query id
		return err
	}
	if err := writeString(c.rw, "[::ffff:127.0.0.1]:0"); err != nil { // client address
		return err
	}
	if err := writeVarUint(c.rw, 0); err != nil { // stage: Complete (2) or Default (0)
		return err
	}
	if err := writeVarUint(c.rw, 0); err != nil { // compression: off (0)
		return err
	}
	if err := writeString(c.rw, query); err != nil {
		return err
	}
	// Empty data block (end of query data)
	if err := writeVarUint(c.rw, clientDataPacket); err != nil {
		return err
	}
	if err := writeString(c.rw, ""); err != nil { // temp table
		return err
	}
	if err := writeVarUint(c.rw, 0); err != nil { // columns
		return err
	}
	if err := writeVarUint(c.rw, 0); err != nil { // rows
		return err
	}
	return c.rw.Flush()
}

func (c *nativeTCPClient) drainServerResponse() error {
	for {
		packetType, err := readVarUint(c.rw)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		switch packetType {
		case serverEndOfStream:
			return nil
		case serverExceptionPacket:
			return c.readException()
		case serverProgressPacket:
			if _, err := readVarUint(c.rw); err != nil { // rows
				return fmt.Errorf("reading progress: %w", err)
			}
			if _, err := readVarUint(c.rw); err != nil { // bytes
				return fmt.Errorf("reading progress: %w", err)
			}
			if _, err := readVarUint(c.rw); err != nil { // total_rows
				return fmt.Errorf("reading progress: %w", err)
			}
		case serverDataPacket:
			// Read block
			if _, err := readString(c.rw); err != nil { // temp table
				return fmt.Errorf("reading data block: %w", err)
			}
			if _, err := readVarUint(c.rw); err != nil { // cols
				return fmt.Errorf("reading data block: %w", err)
			}
			if _, err := readVarUint(c.rw); err != nil { // rows
				return fmt.Errorf("reading data block: %w", err)
			}
		default:
			return nil
		}
	}
}

func (c *nativeTCPClient) readException() error {
	code, err := readVarUint(c.rw)
	if err != nil {
		return fmt.Errorf("reading exception code: %w", err)
	}
	name, err := readString(c.rw)
	if err != nil {
		return fmt.Errorf("reading exception name: %w", err)
	}
	msg, err := readString(c.rw)
	if err != nil {
		return fmt.Errorf("reading exception message: %w", err)
	}
	if _, err := readString(c.rw); err != nil { // stack
		return fmt.Errorf("reading exception stack: %w", err)
	}
	hasNested, err := readVarUint(c.rw)
	if err != nil {
		return fmt.Errorf("reading exception nested flag: %w", err)
	}
	if hasNested != 0 {
		if nestedErr := c.readException(); nestedErr != nil {
			return fmt.Errorf("clickhouse exception %d (%s): %s (nested: %w)", code, name, msg, nestedErr)
		}
	}
	return fmt.Errorf("clickhouse exception %d (%s): %s", code, name, msg)
}

func (c *nativeTCPClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func formatClickHouseValue(val any) string {
	switch v := val.(type) {
	case nil:
		return "NULL"
	case string:
		return "'" + strings.ReplaceAll(strings.ReplaceAll(v, "\\", "\\\\"), "'", "\\'") + "'"
	case time.Time:
		return fmt.Sprintf("'%s'", v.UTC().Format("2006-01-02 15:04:05.000"))
	case []string:
		items := make([]string, len(v))
		for i, s := range v {
			items[i] = "'" + strings.ReplaceAll(strings.ReplaceAll(s, "\\", "\\\\"), "'", "\\'") + "'"
		}
		return "[" + strings.Join(items, ", ") + "]"
	case uint32, uint64, int, int64, int32:
		return fmt.Sprintf("%d", v)
	case bool:
		if v {
			return "1"
		}
		return "0"
	default:
		return fmt.Sprintf("'%v'", v)
	}
}

func writeVarUint(w io.Writer, v uint64) error {
	for v >= 0x80 {
		if _, err := w.Write([]byte{byte(v) | 0x80}); err != nil {
			return err
		}
		v >>= 7
	}
	_, err := w.Write([]byte{byte(v)})
	return err
}

func readVarUint(r io.Reader) (uint64, error) {
	var v uint64
	var shift uint
	buf := make([]byte, 1)
	for {
		if _, err := io.ReadFull(r, buf); err != nil {
			return 0, err
		}
		b := buf[0]
		v |= uint64(b&0x7f) << shift
		if b < 0x80 {
			break
		}
		shift += 7
		if shift >= 64 {
			return 0, errors.New("clickhouse: varint overflow")
		}
	}
	return v, nil
}

func writeString(w io.Writer, s string) error {
	if err := writeVarUint(w, uint64(len(s))); err != nil {
		return err
	}
	_, err := io.WriteString(w, s)
	return err
}

func readString(r io.Reader) (string, error) {
	n, err := readVarUint(r)
	if err != nil {
		return "", err
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}
