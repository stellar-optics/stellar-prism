package sink

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// RecordSchemaVersion is the version of the JSON record schema carried in
// the prism-schema broker header. Bump it when a field is renamed or its
// meaning changes in a way consumers must detect.
const RecordSchemaVersion = "1"

// recordMetadataHeaders returns the broker metadata headers for a record.
// Parameters and values use plain ASCII or decimal strings so broker UIs can
// display them without decoding.
func recordMetadataHeaders(r stream.Record) map[string]string {
	h := map[string]string{
		"prism-record-id": r.ID,
		"prism-kind":      string(r.Kind),
		"prism-ledger":    strconv.FormatUint(uint64(r.Sequence), 10),
		"prism-schema":    RecordSchemaVersion,
	}
	if id := recordContractID(r); id != "" {
		h["prism-contract-id"] = id
	}
	return h
}

func recordContractID(r stream.Record) string {
	switch {
	case r.Event != nil:
		return r.Event.ContractID
	case r.StorageChange != nil:
		return r.StorageChange.ContractID
	case r.WASMDeployment != nil:
		return r.WASMDeployment.ContractID
	default:
		return ""
	}
}

// MarshalRecord renders a record as the one-line JSON object NDJSON emits,
// without the trailing newline.
//
// Sinks that deliver records over another protocol (webhook bodies, archived
// object blocks, syslog messages) use this so every destination shares one
// documented schema. A decoded payload is embedded under the same {type,
// value} envelope lens produces; with decode false the base64 XDR is kept
// under the *Xdr fields.
func MarshalRecord(r stream.Record, decode bool) (json.RawMessage, error) {
	var buf bytes.Buffer
	enc := NewNDJSON(&buf, decode)
	if err := enc.encode(r); err != nil {
		return nil, err
	}
	if err := enc.Flush(); err != nil {
		return nil, fmt.Errorf("encoding record %s: %w", r.ID, err)
	}
	return json.RawMessage(bytes.TrimSuffix(buf.Bytes(), []byte("\n"))), nil
}
