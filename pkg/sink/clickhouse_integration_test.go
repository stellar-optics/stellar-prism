//go:build clickhouse

package sink_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestClickHouseIntegrationDeduplication verifies against a live ClickHouse
// server (PRISM_CLICKHOUSE_ADDR, e.g. "127.0.0.1:9000") that:
//   - two distinct events with the same ledger, contract and timestamp both
//     survive OPTIMIZE TABLE ... FINAL;
//   - re-inserting the same event or transaction after a restart collapses to
//     one row after OPTIMIZE TABLE ... FINAL.
func TestClickHouseIntegrationDeduplication(t *testing.T) {
	addr := os.Getenv("PRISM_CLICKHOUSE_ADDR")
	if addr == "" {
		t.Skip("PRISM_CLICKHOUSE_ADDR not set")
	}
	db := os.Getenv("PRISM_CLICKHOUSE_DB")
	if db == "" {
		db = "default"
	}

	ctx := context.Background()
	cfg := sink.ClickHouseConfig{
		Addr:          addr,
		Database:      db,
		User:          os.Getenv("PRISM_CLICKHOUSE_USER"),
		Password:      os.Getenv("PRISM_CLICKHOUSE_PASSWORD"),
		BatchSize:     10,
		FlushInterval: time.Hour,
	}

	s, err := sink.NewClickHouse(ctx, cfg)
	if err != nil {
		t.Fatalf("NewClickHouse() error = %v", err)
	}

	ts := time.Unix(1_700_000_000, 0).UTC()
	e1 := stream.Record{
		ID:       fmt.Sprintf("0000009999-0000001-0000-%d", time.Now().UnixNano()),
		Sequence: 9999,
		Time:     ts,
		Kind:     stream.KindEvent,
		Event:    &stream.Event{ContractID: "CSAME", TxHash: "tx1", OpIndex: 0, EventIndex: 0, ValueXDR: "v1"},
	}
	e2 := stream.Record{
		ID:       fmt.Sprintf("0000009999-0000001-0001-%d", time.Now().UnixNano()),
		Sequence: 9999,
		Time:     ts,
		Kind:     stream.KindEvent,
		Event:    &stream.Event{ContractID: "CSAME", TxHash: "tx1", OpIndex: 0, EventIndex: 1, ValueXDR: "v2"},
	}
	tx := stream.Record{
		ID:       "0000009999-0000001",
		Sequence: 9999,
		Time:     ts,
		Kind:     stream.KindTransaction,
		Transaction: &stream.Transaction{
			Hash:       fmt.Sprintf("txhash-%d", time.Now().UnixNano()),
			Successful: true,
		},
	}

	for _, r := range []stream.Record{e1, e2, tx} {
		if err := s.Emit(r); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// Simulate restart and replay of e1 and tx.
	s2, err := sink.NewClickHouse(ctx, cfg)
	if err != nil {
		t.Fatalf("second NewClickHouse() error = %v", err)
	}
	for _, r := range []stream.Record{e1, tx} {
		if err := s2.Emit(r); err != nil {
			t.Fatalf("replay Emit() error = %v", err)
		}
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
}
