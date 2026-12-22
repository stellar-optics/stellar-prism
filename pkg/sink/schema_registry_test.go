package sink_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type mockKafkaProducer struct {
	msgs []sink.KafkaMessage
}

func (m *mockKafkaProducer) WriteMessages(_ context.Context, msgs ...sink.KafkaMessage) error {
	m.msgs = append(m.msgs, msgs...)
	return nil
}

func (m *mockKafkaProducer) Close() error { return nil }

func TestKafkaAvroAndProtobufRoundTripWithMockRegistry(t *testing.T) {
	t.Parallel()

	var registerCalls atomic.Int32
	registered := make(map[string]struct {
		ID         uint32
		Schema     string
		SchemaType sink.SchemaType
	})

	registrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			var req struct {
				Schema     string          `json:"schema"`
				SchemaType sink.SchemaType `json:"schemaType"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			id := uint32(registerCalls.Add(1))
			registered[r.URL.Path] = struct {
				ID         uint32
				Schema     string
				SchemaType sink.SchemaType
			}{ID: id, Schema: req.Schema, SchemaType: req.SchemaType}
			_ = json.NewEncoder(w).Encode(map[string]uint32{"id": id})
			return
		}
		http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
	}))
	defer registrySrv.Close()

	regClient, err := sink.NewSchemaRegistryClient(sink.SchemaRegistryConfig{
		URL:      registrySrv.URL,
		Username: "prism",
		Password: "secret",
		Client:   registrySrv.Client(),
	})
	if err != nil {
		t.Fatalf("NewSchemaRegistryClient() error = %v", err)
	}

	rec := stream.Record{
		Kind:   stream.KindEvent,
		ID:     "0000000100-0000000001-0000000000",
		Ledger: 100,
		Time:   time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC),
		Event: &stream.Event{
			ID:         "0000000100-0000000001-0000000000",
			Ledger:     100,
			ContractID: "CDLZF123",
			TxHash:     "txhash-abc",
		},
	}

	t.Run("avro", func(t *testing.T) {
		prod := &mockKafkaProducer{}
		k, err := sink.NewKafka(sink.KafkaConfig{
			Topic:          "events.avro",
			Format:         sink.KafkaFormatAvro,
			SchemaRegistry: regClient,
		}, prod)
		if err != nil {
			t.Fatalf("NewKafka() error = %v", err)
		}
		if err := k.Emit(rec); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
		if err := k.Emit(rec); err != nil {
			t.Fatalf("second Emit() error = %v", err)
		}
		if len(prod.msgs) != 2 {
			t.Fatalf("msgs = %d, want 2", len(prod.msgs))
		}
		id, env, err := sink.DecodeConfluentAvro(prod.msgs[0].Value)
		if err != nil {
			t.Fatalf("DecodeConfluentAvro() error = %v", err)
		}
		if id == 0 || env.Kind != "event" || env.Ledger != 100 || env.ContractID == nil || *env.ContractID != "CDLZF123" {
			t.Errorf("decoded Avro = (id=%d, %+v)", id, env)
		}
	})

	t.Run("protobuf", func(t *testing.T) {
		prod := &mockKafkaProducer{}
		k, err := sink.NewKafka(sink.KafkaConfig{
			Topic:          "events.pb",
			Format:         sink.KafkaFormatProtobuf,
			SchemaRegistry: regClient,
		}, prod)
		if err != nil {
			t.Fatalf("NewKafka() error = %v", err)
		}
		if err := k.Emit(rec); err != nil {
			t.Fatalf("Emit() error = %v", err)
		}
		if len(prod.msgs) != 1 {
			t.Fatalf("msgs = %d, want 1", len(prod.msgs))
		}
		id, env, err := sink.DecodeConfluentProtobuf(prod.msgs[0].Value)
		if err != nil {
			t.Fatalf("DecodeConfluentProtobuf() error = %v", err)
		}
		if id == 0 || env.Kind != "event" || env.Ledger != 100 || env.TxHash == nil || *env.TxHash != "txhash-abc" {
			t.Errorf("decoded Protobuf = (id=%d, %+v)", id, env)
		}
	})

	if registerCalls.Load() != 2 {
		t.Errorf("registerCalls = %d, want 2 (cached per subject)", registerCalls.Load())
	}
}
