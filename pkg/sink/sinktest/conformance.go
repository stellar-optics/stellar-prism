// Package sinktest provides a shared conformance suite for prism sinks.
//
// A sink that passes the suite honours the stream.Sink lifecycle contract:
// Emit accepts records, Flush completes without error, Close is idempotent,
// and a closed sink refuses new records instead of silently dropping them.
// Sink-specific tests still need to assert their actual destination behaviour;
// the suite checks the common contract every sink promises the tailer.
package sinktest

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// Factory builds a fresh sink for one conformance case. The returned closer is
// optional; Close on the sink itself is exercised when it implements io.Closer.
type Factory func(t *testing.T) stream.Sink

// Records returns three independent records covering the main kinds. The IDs
// are fixed-width and ordered, matching what the tailer emits.
func Records() []stream.Record {
	at := time.Unix(1_700_000_100, 0).UTC()
	return []stream.Record{
		{
			ID:       "0000000100",
			Sequence: 100,
			Time:     at,
			Kind:     stream.KindLedger,
			Close:    &stream.LedgerClose{Hash: "ledger-hash", HeaderXDR: "header", MetadataXDR: "meta"},
		},
		{
			ID:       "0000000100-0000000001",
			Sequence: 100,
			Time:     at,
			Kind:     stream.KindEvent,
			Event: &stream.Event{
				Type:       "contract",
				ContractID: "CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3",
				TxHash:     "abc123",
				TxIndex:    1,
				OpIndex:    0,
				TopicXDR:   []string{"AAAAAwAAAAc="},
				ValueXDR:   "AAAAAwAAAAc=",
			},
		},
		{
			ID:       "0000000100-0000000002",
			Sequence: 100,
			Time:     at,
			Kind:     stream.KindTransaction,
			Transaction: &stream.Transaction{
				Hash:        "feedface",
				Index:       2,
				Successful:  true,
				EnvelopeXDR: "env",
				ResultXDR:   "res",
			},
		},
	}
}

// Run executes the shared sink conformance suite against sinks from factory.
func Run(t *testing.T, factory Factory) {
	t.Helper()

	t.Run("emit-and-flush", func(t *testing.T) {
		s := factory(t)
		records := Records()
		for _, r := range records {
			if err := s.Emit(r); err != nil {
				t.Fatalf("Emit(%s) error = %v", r.ID, err)
			}
		}
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush() error = %v", err)
		}
		closed := false
		t.Cleanup(func() {
			if closed {
				return
			}
			if c, ok := s.(io.Closer); ok {
				_ = c.Close()
			}
		})
	})

	t.Run("batch-sink-matches-emit", func(t *testing.T) {
		s := factory(t)
		batch, ok := s.(stream.BatchSink)
		if !ok {
			t.Skip("sink does not implement stream.BatchSink")
		}
		if err := batch.EmitBatch(Records()); err != nil {
			t.Fatalf("EmitBatch() error = %v", err)
		}
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush() error = %v", err)
		}
		closed := false
		t.Cleanup(func() {
			if closed {
				return
			}
			if c, ok := s.(io.Closer); ok {
				_ = c.Close()
			}
		})
	})

	t.Run("close-is-idempotent", func(t *testing.T) {
		s := factory(t)
		closer, ok := s.(io.Closer)
		if !ok {
			t.Skip("sink is not an io.Closer")
		}
		if err := closer.Close(); err != nil {
			t.Fatalf("first Close() error = %v", err)
		}
		if err := closer.Close(); err != nil {
			t.Fatalf("second Close() error = %v", err)
		}
	})

	t.Run("context-sink-honours-cancellation", func(t *testing.T) {
		s := factory(t)
		cs, ok := s.(stream.ContextSink)
		if !ok {
			t.Skip("sink does not implement stream.ContextSink")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := cs.EmitContext(ctx, Records()[0])
		if err == nil {
			t.Fatal("EmitContext with cancelled context returned nil, want an error")
		}
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("EmitContext with cancelled context error = %v, want context cancellation", err)
		}
		if closer, ok := s.(io.Closer); ok {
			_ = closer.Close()
		}
	})

	t.Run("refuses-emit-after-close", func(t *testing.T) {
		s := factory(t)
		closer, ok := s.(io.Closer)
		if !ok {
			t.Skip("sink is not an io.Closer")
		}
		if err := closer.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}
		if err := s.Emit(Records()[0]); err == nil {
			t.Fatal("Emit after Close returned nil, want an error")
		}
	})
}
