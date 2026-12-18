package sink_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestMarshalRecordIncludesCAP67StageAndSource(t *testing.T) {
	t.Parallel()
	rec := stream.Record{
		ID:       "0000001000-0000001-0000",
		Sequence: 1000,
		Time:     time.Unix(1_700_000_000, 0).UTC(),
		Kind:     stream.KindEvent,
		Event: &stream.Event{
			Type:       "contract",
			Stage:      stream.EventStageBeforeAllTxs,
			Source:     stream.EventSourceClassic,
			ContractID: "CAAA",
		},
	}

	raw, err := sink.MarshalRecord(rec, false)
	if err != nil {
		t.Fatalf("MarshalRecord() error = %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("unmarshal error = %v", err)
	}
	if obj["stage"] != stream.EventStageBeforeAllTxs {
		t.Errorf("stage = %v, want %q", obj["stage"], stream.EventStageBeforeAllTxs)
	}
	if obj["source"] != stream.EventSourceClassic {
		t.Errorf("source = %v, want %q", obj["source"], stream.EventSourceClassic)
	}

	// Empty stage/source must be omitted.
	rec.Event.Stage = ""
	rec.Event.Source = ""
	rawOmit, err := sink.MarshalRecord(rec, false)
	if err != nil {
		t.Fatalf("MarshalRecord() error = %v", err)
	}
	var objOmit map[string]any
	if err := json.Unmarshal(rawOmit, &objOmit); err != nil {
		t.Fatalf("unmarshal error = %v", err)
	}
	if _, ok := objOmit["stage"]; ok {
		t.Errorf("expected stage to be omitted when empty, got %v", objOmit["stage"])
	}
	if _, ok := objOmit["source"]; ok {
		t.Errorf("expected source to be omitted when empty, got %v", objOmit["source"])
	}
}
