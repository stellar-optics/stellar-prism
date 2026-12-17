package sink

import (
	"context"
	"testing"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestKafkaKeyAlwaysReturnsAKey pins the fallback chain, including the
// degenerate record with no payload, which must still key by record ID rather
// than falling through to an empty key.
type capturingKafkaProducer struct {
	msgs []KafkaMessage
}

func (p *capturingKafkaProducer) WriteMessages(_ context.Context, msgs ...KafkaMessage) error {
	p.msgs = append(p.msgs, msgs...)
	return nil
}

func (p *capturingKafkaProducer) Close() error { return nil }

func TestKafkaEmitAttachesMetadataHeaders(t *testing.T) {
	t.Parallel()

	producer := &capturingKafkaProducer{}
	k, err := NewKafka(KafkaConfig{Topic: "events"}, producer)
	if err != nil {
		t.Fatalf("NewKafka() error = %v", err)
	}
	record := stream.Record{
		ID: "0000000000005400-0000000003", Sequence: 5400, Kind: stream.KindEvent,
		Event: &stream.Event{ContractID: "CABC", TxHash: "tx", Type: "contract"},
	}
	if err := k.Emit(record); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if len(producer.msgs) != 1 {
		t.Fatalf("published %d messages, want 1", len(producer.msgs))
	}
	got := producer.msgs[0].Headers
	want := map[string]string{
		"prism-record-id":   record.ID,
		"prism-kind":        "event",
		"prism-ledger":      "5400",
		"prism-contract-id": "CABC",
		"prism-schema":      RecordSchemaVersion,
	}
	for key, value := range want {
		if string(got[key]) != value {
			t.Errorf("header %s = %q, want %q", key, got[key], value)
		}
	}
}

func TestKafkaHeadersCanBeDisabled(t *testing.T) {
	t.Parallel()

	producer := &capturingKafkaProducer{}
	k, err := NewKafka(KafkaConfig{Topic: "events", DisableHeaders: true}, producer)
	if err != nil {
		t.Fatalf("NewKafka() error = %v", err)
	}
	if err := k.Emit(stream.Record{ID: "1", Sequence: 1, Kind: stream.KindLedger}); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if len(producer.msgs) != 1 || len(producer.msgs[0].Headers) != 0 {
		t.Fatalf("headers = %v, want none when disabled", producer.msgs[0].Headers)
	}
}

func TestKafkaKeyAlwaysReturnsAKey(t *testing.T) {
	t.Parallel()

	bare := stream.Record{ID: "0000000001"}
	for _, by := range []KafkaPartition{PartitionContract, PartitionTx, PartitionRecord} {
		if got := string(kafkaKey(bare, by)); got != bare.ID {
			t.Errorf("kafkaKey(bare, %q) = %q, want the record ID %q", by, got, bare.ID)
		}
	}

	closeOnly := stream.Record{ID: "ledger", Close: &stream.LedgerClose{}}
	if got := string(kafkaKey(closeOnly, PartitionContract)); got != closeOnly.ID {
		t.Errorf("kafkaKey(ledger without hash, contract) = %q, want %q", got, closeOnly.ID)
	}
}
