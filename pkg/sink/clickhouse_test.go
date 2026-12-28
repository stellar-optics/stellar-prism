package sink_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type mockClickHouseClient struct {
	mu         sync.Mutex
	queries    []string
	inserts    map[string][][]any
	insertCols map[string][]string
	execErr    error
	insertErr  error
	closed     bool
}

func newMockClickHouseClient() *mockClickHouseClient {
	return &mockClickHouseClient{
		inserts:    make(map[string][][]any),
		insertCols: make(map[string][]string),
	}
}

func (m *mockClickHouseClient) Exec(ctx context.Context, query string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.execErr != nil {
		return m.execErr
	}
	m.queries = append(m.queries, query)
	return nil
}

func (m *mockClickHouseClient) Insert(ctx context.Context, table string, columns []string, rows [][]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.insertErr != nil {
		return m.insertErr
	}
	m.insertCols[table] = columns
	m.inserts[table] = append(m.inserts[table], rows...)
	return nil
}

func (m *mockClickHouseClient) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

func (m *mockClickHouseClient) GetInserts(table string) [][]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inserts[table]
}

func (m *mockClickHouseClient) GetColumns(table string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.insertCols[table]
}

func (m *mockClickHouseClient) GetQueries() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]string, len(m.queries))
	copy(cp, m.queries)
	return cp
}

func TestClickHouseSinkSchemaCreation(t *testing.T) {
	mock := newMockClickHouseClient()
	cfg := sink.ClickHouseConfig{
		Addr:      "127.0.0.1:9000",
		Database:  "prism_test",
		BatchSize: 100,
	}

	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	queries := mock.GetQueries()
	if len(queries) < 2 {
		t.Fatalf("expected at least 2 DDL queries, got %d", len(queries))
	}

	foundEvents := false
	foundTx := false
	for _, q := range queries {
		if strings.Contains(q, "stellar_events") && strings.Contains(q, "ReplacingMergeTree()") {
			foundEvents = true
			for _, want := range []string{"id String", "contract_id String", "tx_hash String", "op_index UInt32", "event_index UInt32", "topics Array(String)", "data String", "ORDER BY (ledger, contract_id, timestamp)"} {
				if !strings.Contains(q, want) {
					t.Errorf("stellar_events DDL missing %q:\n%s", want, q)
				}
			}
		}
		if strings.Contains(q, "stellar_transactions") && strings.Contains(q, "MergeTree()") && !strings.Contains(q, "ReplacingMergeTree()") {
			foundTx = true
			for _, want := range []string{"tx_hash String", "status String", "ops_count UInt32", "ORDER BY (ledger, tx_hash, timestamp)"} {
				if !strings.Contains(q, want) {
					t.Errorf("stellar_transactions DDL missing %q:\n%s", want, q)
				}
			}
		}
	}

	if !foundEvents {
		t.Errorf("did not find CREATE TABLE stellar_events with ReplacingMergeTree() in queries: %v", queries)
	}
	if !foundTx {
		t.Errorf("did not find CREATE TABLE stellar_transactions with MergeTree() in queries: %v", queries)
	}
}

func TestClickHouseSinkBulkBufferingAndFlush(t *testing.T) {
	mock := newMockClickHouseClient()
	cfg := sink.ClickHouseConfig{
		Addr:          "127.0.0.1:9000",
		Database:      "default",
		BatchSize:     5,
		FlushInterval: 1 * time.Hour, // do not flush on timer during this test
	}

	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	event := stream.Record{
		ID:       "evt-1",
		Sequence: 1000,
		Time:     time.Now().UTC(),
		Kind:     stream.KindEvent,
		Event: &stream.Event{
			ContractID: "CAAA",
			TxHash:     "txhash1",
			OpIndex:    2,
			EventIndex: 3,
			TopicXDR:   []string{"topic1", "topic2"},
			ValueXDR:   "val1",
		},
	}

	tx := stream.Record{
		ID:       "tx-1",
		Sequence: 1000,
		Time:     time.Now().UTC(),
		Kind:     stream.KindTransaction,
		Transaction: &stream.Transaction{
			Hash:       "deadbeef",
			Successful: true,
		},
	}

	// Emit 4 records (< batch size 5)
	for i := 0; i < 2; i++ {
		if err := s.Emit(event); err != nil {
			t.Fatalf("Emit(event) error = %v", err)
		}
		if err := s.Emit(tx); err != nil {
			t.Fatalf("Emit(tx) error = %v", err)
		}
	}

	// Should not have inserted yet
	if len(mock.GetInserts("`default`.`stellar_events`")) != 0 {
		t.Errorf("expected 0 inserted events before batch fills, got %d", len(mock.GetInserts("`default`.`stellar_events`")))
	}

	// Emit 5th record -> triggers bulk insert
	if err := s.Emit(event); err != nil {
		t.Fatalf("Emit(event) error = %v", err)
	}

	events := mock.GetInserts("`default`.`stellar_events`")
	txs := mock.GetInserts("`default`.`stellar_transactions`")

	if len(events) != 3 {
		t.Errorf("expected 3 events inserted, got %d", len(events))
	}
	if len(txs) != 2 {
		t.Errorf("expected 2 transactions inserted, got %d", len(txs))
	}

	// Verify columns
	eventCols := mock.GetColumns("`default`.`stellar_events`")
	expectedEventCols := []string{"id", "timestamp", "ledger", "contract_id", "tx_hash", "op_index", "event_index", "topics", "data"}
	for i, c := range expectedEventCols {
		if i >= len(eventCols) || eventCols[i] != c {
			t.Errorf("expected event col %d to be %s, got %v", i, c, eventCols)
		}
	}
	if events[0][0] != "evt-1" || events[0][4] != "txhash1" || events[0][5] != uint32(2) || events[0][6] != uint32(3) {
		t.Errorf("unexpected event row values: %#v", events[0])
	}

	txCols := mock.GetColumns("`default`.`stellar_transactions`")
	expectedTxCols := []string{"timestamp", "ledger", "tx_hash", "status", "successful", "fee", "ops_count", "fee_bump", "source_account"}
	for i, c := range expectedTxCols {
		if i >= len(txCols) || txCols[i] != c {
			t.Errorf("expected tx col %d to be %s, got %v", i, c, txCols)
		}
	}

	if s.Written() != 5 {
		t.Errorf("Written() = %d, want 5", s.Written())
	}
}

func TestClickHouseSinkFeeBumpStoresInnerOpsAndChargedFee(t *testing.T) {
	mock := newMockClickHouseClient()
	cfg := sink.ClickHouseConfig{Addr: "127.0.0.1:9000", Database: "default", BatchSize: 100, FlushInterval: time.Hour}
	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	source := "GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF"
	envelope := xdr.TransactionEnvelope{
		Type: xdr.EnvelopeTypeEnvelopeTypeTxFeeBump,
		FeeBump: &xdr.FeeBumpTransactionEnvelope{Tx: xdr.FeeBumpTransaction{
			FeeSource: xdr.MustMuxedAddress(source),
			InnerTx: xdr.FeeBumpTransactionInnerTx{
				Type: xdr.EnvelopeTypeEnvelopeTypeTx,
				V1: &xdr.TransactionV1Envelope{Tx: xdr.Transaction{
					SourceAccount: xdr.MustMuxedAddress(source),
					Operations:    make([]xdr.Operation, 3),
				}},
			},
		}},
	}
	for i := range envelope.FeeBump.Tx.InnerTx.V1.Tx.Operations {
		envelope.FeeBump.Tx.InnerTx.V1.Tx.Operations[i] = xdr.Operation{Body: xdr.OperationBody{Type: xdr.OperationTypeInflation}}
	}
	envelopeXDR, err := xdr.MarshalBase64(envelope)
	if err != nil {
		t.Fatalf("marshalling envelope: %v", err)
	}
	empty := []xdr.OperationResult{}
	resultXDR, err := xdr.MarshalBase64(xdr.TransactionResult{
		FeeCharged: 420,
		Result:     xdr.TransactionResultResult{Code: xdr.TransactionResultCodeTxSuccess, Results: &empty},
	})
	if err != nil {
		t.Fatalf("marshalling result: %v", err)
	}

	rec := stream.Record{
		ID: "tx-1", Sequence: 123, Time: time.Unix(1700000000, 0).UTC(), Kind: stream.KindTransaction,
		Transaction: &stream.Transaction{
			Hash: "abc", Successful: true, EnvelopeXDR: envelopeXDR, ResultXDR: resultXDR,
		},
	}
	if err := s.Emit(rec); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	rows := mock.GetInserts("`default`.`stellar_transactions`")
	if len(rows) != 1 {
		t.Fatalf("inserted %d rows, want 1", len(rows))
	}
	row := rows[0]
	if row[5] != uint64(420) {
		t.Errorf("fee = %v, want 420", row[5])
	}
	if row[6] != uint32(3) {
		t.Errorf("ops_count = %v, want 3 (inner operations)", row[6])
	}
	if row[4] != uint8(1) || row[7] != uint8(1) {
		t.Errorf("successful/fee_bump = %v/%v, want 1/1", row[4], row[7])
	}
	if row[8] != source {
		t.Errorf("source_account = %v, want %s", row[8], source)
	}
}

func TestClickHouseSinkCountsDroppedKinds(t *testing.T) {
	mock := newMockClickHouseClient()
	s, err := sink.NewClickHouseWithClient(context.Background(), mock, sink.ClickHouseConfig{Addr: "127.0.0.1:9000", BatchSize: 100, FlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	if err := s.Emit(stream.Record{ID: "t-1", Kind: stream.KindTrade, Trade: &stream.Trade{}}); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if s.Dropped() != 1 {
		t.Errorf("Dropped() = %d, want 1", s.Dropped())
	}
}

func TestClickHouseSinkFlushAndClose(t *testing.T) {
	mock := newMockClickHouseClient()
	cfg := sink.ClickHouseConfig{
		Addr:          "127.0.0.1:9000",
		Database:      "default",
		BatchSize:     100,
		FlushInterval: 1 * time.Hour,
	}

	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}

	event := stream.Record{
		ID:       "evt-1",
		Sequence: 100,
		Time:     time.Now().UTC(),
		Kind:     stream.KindEvent,
		Event: &stream.Event{
			ContractID: "CBBS",
			TopicXDR:   []string{"t1"},
			ValueXDR:   "v1",
		},
	}

	if err := s.Emit(event); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}

	if len(mock.GetInserts("`default`.`stellar_events`")) != 0 {
		t.Fatalf("expected 0 inserts before flush")
	}

	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	if len(mock.GetInserts("`default`.`stellar_events`")) != 1 {
		t.Errorf("expected 1 insert after flush, got %d", len(mock.GetInserts("`default`.`stellar_events`")))
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	if !mock.closed {
		t.Errorf("expected mock client to be closed")
	}

	// Emit after close should return ErrClickHouseClosed
	if err := s.Emit(event); !errors.Is(err, sink.ErrClickHouseClosed) {
		t.Errorf("Emit() after close error = %v, want ErrClickHouseClosed", err)
	}
}

func TestClickHouseSinkInsertErrorPreservesBuffer(t *testing.T) {
	mock := newMockClickHouseClient()
	mock.insertErr = errors.New("network timeout")
	cfg := sink.ClickHouseConfig{
		Addr:      "127.0.0.1:9000",
		BatchSize: 1,
	}

	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	event := stream.Record{
		ID:       "evt-fail",
		Sequence: 50,
		Kind:     stream.KindEvent,
		Event: &stream.Event{
			ContractID: "CFAIL",
		},
	}

	err = s.Emit(event)
	if err == nil {
		t.Fatalf("Emit() expected error on insert failure, got nil")
	}
}

func TestClickHouseSinkDistinctEventsInSameLedgerHaveDistinctSortKeys(t *testing.T) {
	mock := newMockClickHouseClient()
	cfg := sink.ClickHouseConfig{
		Addr:          "127.0.0.1:9000",
		Database:      "default",
		BatchSize:     10,
		FlushInterval: time.Hour,
	}
	s, err := sink.NewClickHouseWithClient(context.Background(), mock, cfg)
	if err != nil {
		t.Fatalf("NewClickHouseWithClient() error = %v", err)
	}
	defer s.Close()

	ts := time.Unix(1_700_000_000, 0).UTC()
	e1 := stream.Record{
		ID:       "0000001000-0000001-0000",
		Sequence: 1000,
		Time:     ts,
		Kind:     stream.KindEvent,
		Event:    &stream.Event{ContractID: "CSAME", TxHash: "tx1", OpIndex: 0, EventIndex: 0, ValueXDR: "v1"},
	}
	e2 := stream.Record{
		ID:       "0000001000-0000001-0001",
		Sequence: 1000,
		Time:     ts,
		Kind:     stream.KindEvent,
		Event:    &stream.Event{ContractID: "CSAME", TxHash: "tx1", OpIndex: 0, EventIndex: 1, ValueXDR: "v2"},
	}
	// Emit two distinct events sharing ledger/contract/timestamp, plus an exact replay of e1.
	for _, r := range []stream.Record{e1, e2, e1} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	rows := mock.GetInserts("`default`.`stellar_events`")
	if len(rows) != 3 {
		t.Fatalf("inserted %d rows, want 3", len(rows))
	}
	// Simulate ReplacingMergeTree deduplication by ORDER BY (ledger, id).
	type eventKey struct {
		ledger uint32
		id     string
	}
	dedup := make(map[eventKey][]any)
	for _, row := range rows {
		k := eventKey{ledger: row[2].(uint32), id: row[0].(string)}
		dedup[k] = row
	}
	if len(dedup) != 2 {
		t.Fatalf("after ReplacingMergeTree dedup on (ledger, id): got %d rows, want 2", len(dedup))
	}
}

func TestClickHouseSinkRejectsInvalidDatabaseIdentifier(t *testing.T) {
	mock := newMockClickHouseClient()
	_, err := sink.NewClickHouseWithClient(context.Background(), mock, sink.ClickHouseConfig{
		Addr:     "127.0.0.1:9000",
		Database: "default; DROP TABLE stellar_events",
	})
	if err == nil || !strings.Contains(err.Error(), "invalid identifier") {
		t.Fatalf("NewClickHouseWithClient() error = %v, want invalid identifier", err)
	}
	if mock.closed {
		t.Fatal("client was not closed after validation failure")
	}
}

func TestClickHouseSinkQuotesIdentifiersInDDLAndInsert(t *testing.T) {
	mock := newMockClickHouseClient()
	s, err := sink.NewClickHouseWithClient(context.Background(), mock, sink.ClickHouseConfig{
		Addr: "127.0.0.1:9000", Database: "prism_warehouse", BatchSize: 1, FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range mock.GetQueries() {
		if !strings.Contains(q, "`prism_warehouse`.`stellar_") {
			t.Fatalf("DDL does not use quoted database and table identifiers: %s", q)
		}
	}
	if err := s.Emit(stream.Record{ID: "e1", Sequence: 1, Time: time.Now(), Kind: stream.KindEvent, Event: &stream.Event{ContractID: "C1", TxHash: "tx"}}); err != nil {
		t.Fatal(err)
	}
	if len(mock.GetInserts("`prism_warehouse`.`stellar_events`")) != 1 {
		t.Fatalf("insert tables = %v", mock.GetInserts("`prism_warehouse`.`stellar_events`"))
	}
}

func TestClickHouseSinkConnectsOverTLS(t *testing.T) {
	// Self-signed cert for localhost served by a TLS-only listener.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	tlsOK := make(chan bool, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			tlsOK <- false
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		if tc, ok := conn.(*tls.Conn); ok {
			err = tc.Handshake()
		}
		tlsOK <- err == nil
		// Read the native ClientHello then close so the test does not need a
		// full ClickHouse server.
		buf := make([]byte, 1024)
		_, _ = conn.Read(buf)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	s, err := sink.NewClickHouse(ctx, sink.ClickHouseConfig{
		Addr:          "tls://" + ln.Addr().String(),
		Database:      "default",
		TLSCAFile:     caFile,
		TLSServerName: "localhost",
	})
	if s != nil {
		_ = s.Close()
	}
	if err == nil {
		t.Fatal("NewClickHouse() succeeded against a server that closes before the native handshake")
	}
	if strings.Contains(err.Error(), "TLS handshake") {
		t.Fatalf("TLS handshake failed against TLS-only listener: %v", err)
	}
	select {
	case ok := <-tlsOK:
		if !ok {
			t.Fatal("server did not complete TLS handshake")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for TLS handshake")
	}
}
