package sink_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestKinesisSinkBatchingAndPartialFailureRetries(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	var receivedCounts []int
	var receivedKeys [][]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Amz-Target"); got != "Kinesis_20131202.PutRecords" {
			http.Error(w, "unexpected target: "+got, http.StatusBadRequest)
			return
		}
		if !strings.Contains(r.Header.Get("Authorization"), "/kinesis/aws4_request") {
			http.Error(w, "missing kinesis sigv4", http.StatusForbidden)
			return
		}

		var req struct {
			StreamName string `json:"StreamName"`
			Records    []struct {
				Data         string `json:"Data"`
				PartitionKey string `json:"PartitionKey"`
			} `json:"Records"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		n := calls.Add(1)
		receivedCounts = append(receivedCounts, len(req.Records))
		var keys []string
		for _, rec := range req.Records {
			keys = append(keys, rec.PartitionKey)
		}
		receivedKeys = append(receivedKeys, keys)

		type respEntry struct {
			SequenceNumber string `json:"SequenceNumber,omitempty"`
			ShardId        string `json:"ShardId,omitempty"`
			ErrorCode      string `json:"ErrorCode,omitempty"`
			ErrorMessage   string `json:"ErrorMessage,omitempty"`
		}
		entries := make([]respEntry, len(req.Records))
		failed := 0
		if n == 1 {
			// Fail only the second record on the first call to verify partial retry.
			entries[0] = respEntry{SequenceNumber: "seq-1", ShardId: "shardId-0"}
			entries[1] = respEntry{ErrorCode: "ProvisionedThroughputExceededException", ErrorMessage: "slow down"}
			entries[2] = respEntry{SequenceNumber: "seq-3", ShardId: "shardId-0"}
			failed = 1
		} else {
			for i := range entries {
				entries[i] = respEntry{SequenceNumber: "seq-ok", ShardId: "shardId-0"}
			}
		}

		_ = json.NewEncoder(w).Encode(map[string]any{
			"FailedRecordCount": failed,
			"Records":           entries,
		})
	}))
	defer srv.Close()

	ks, err := sink.NewKinesisSink(sink.KinesisOptions{
		Stream:         "stellar-events",
		Region:         "us-east-1",
		Endpoint:       srv.URL,
		Credentials:    credentials.NewStaticCredentialsProvider("AKIA", "secret", "tok"),
		RetryBaseDelay: time.Millisecond,
		RetryMaxDelay:  2 * time.Millisecond,
		Client:         srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewKinesisSink() error = %v", err)
	}

	records := []stream.Record{
		{Kind: stream.KindEvent, ID: "0000000001-0000000001-0000000000", Sequence: 1, Event: &stream.Event{ContractID: "C-A", TxHash: "tx-1"}},
		{Kind: stream.KindEvent, ID: "0000000001-0000000002-0000000000", Sequence: 1, Event: &stream.Event{ContractID: "C-B", TxHash: "tx-2"}},
		{Kind: stream.KindEvent, ID: "0000000001-0000000003-0000000000", Sequence: 1, Event: &stream.Event{ContractID: "C-C", TxHash: "tx-3"}},
	}
	if err := ks.EmitBatch(records); err != nil {
		t.Fatalf("EmitBatch() error = %v", err)
	}

	if calls.Load() != 2 {
		t.Fatalf("PutRecords calls = %d, want 2", calls.Load())
	}
	if receivedCounts[0] != 3 || receivedCounts[1] != 1 {
		t.Errorf("batch sizes = %v, want [3 1]", receivedCounts)
	}
	if receivedKeys[1][0] != "C-B" {
		t.Errorf("retried partition key = %q, want C-B", receivedKeys[1][0])
	}
}

func TestKinesisSinkExhaustsRetriesOnPersistentPartialFailure(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"FailedRecordCount": 1,
			"Records": []map[string]string{
				{"ErrorCode": "ProvisionedThroughputExceededException", "ErrorMessage": "throttled"},
			},
		})
	}))
	defer srv.Close()

	ks, err := sink.NewKinesisSink(sink.KinesisOptions{
		Stream:         "stellar-events",
		Endpoint:       srv.URL,
		Credentials:    credentials.NewStaticCredentialsProvider("AKIA", "secret", ""),
		MaxRetries:     1,
		RetryBaseDelay: time.Millisecond,
		RetryMaxDelay:  2 * time.Millisecond,
		Client:         srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewKinesisSink() error = %v", err)
	}

	err = ks.Emit(stream.Record{Kind: stream.KindLedger, ID: "0000000001", Sequence: 1})
	if err == nil || !strings.Contains(err.Error(), "ProvisionedThroughputExceededException") {
		t.Fatalf("Emit() error = %v, want ProvisionedThroughputExceededException", err)
	}
}
