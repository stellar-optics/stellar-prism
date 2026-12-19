package cli

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

func cliTTLWarningMeta(t *testing.T) string {
	t.Helper()
	addr := cliContractAddress()
	key := xdr.Uint32(7)
	val := xdr.Uint32(1)
	data := xdr.LedgerEntry{
		LastModifiedLedgerSeq: 1000,
		Data: xdr.LedgerEntryData{
			Type: xdr.LedgerEntryTypeContractData,
			ContractData: &xdr.ContractDataEntry{
				Contract:   addr,
				Key:        xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &key},
				Durability: xdr.ContractDataDurabilityPersistent,
				Val:        xdr.ScVal{Type: xdr.ScValTypeScvU32, U32: &val},
			},
		},
	}
	ledgerKey, err := data.LedgerKey()
	if err != nil {
		t.Fatalf("LedgerKey() error = %v", err)
	}
	raw, err := ledgerKey.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary() error = %v", err)
	}
	sum := sha256.Sum256(raw)
	ttl := xdr.LedgerEntry{
		LastModifiedLedgerSeq: 1000,
		Data: xdr.LedgerEntryData{
			Type: xdr.LedgerEntryTypeTtl,
			Ttl:  &xdr.TtlEntry{KeyHash: xdr.Hash(sum), LiveUntilLedgerSeq: xdr.Uint32(2000)},
		},
	}
	meta := xdr.TransactionMeta{
		V: 4,
		V4: &xdr.TransactionMetaV4{
			TxChangesBefore: xdr.LedgerEntryChanges{
				{Type: xdr.LedgerEntryChangeTypeLedgerEntryCreated, Created: &data},
				{Type: xdr.LedgerEntryChangeTypeLedgerEntryCreated, Created: &ttl},
			},
		},
	}
	b, err := meta.MarshalBinary()
	if err != nil {
		t.Fatalf("marshalling meta: %v", err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

func TestStorageTTLWarningFlagDurationConversion(t *testing.T) {
	srv := fakerpc.NewTransactionServer([]protocol.TransactionInfo{
		cliTransaction(1000, "abc", protocol.TransactionStatusSuccess, "", cliTTLWarningMeta(t)),
	})
	withFake(t, srv)

	stdout, stderr, err := run(t, "storage", "--from", "1000", "--json", "--ttl-warning-ledgers", "7d")
	if err != nil {
		t.Fatalf("Execute() error = %v\n%s", err, stderr)
	}
	var found bool
	for _, line := range nonEmptyLines(stdout) {
		var rec struct {
			EntryType           string `json:"entryType"`
			TTLWarning          bool   `json:"ttlWarning"`
			TTLWarningThreshold uint32 `json:"ttlWarningThreshold"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid JSON: %v\n%s", err, line)
		}
		if rec.EntryType == "ttl" {
			found = true
			if rec.TTLWarningThreshold != 120960 {
				t.Errorf("ttlWarningThreshold = %d, want 120960", rec.TTLWarningThreshold)
			}
			if !rec.TTLWarning {
				t.Error("ttlWarning = false, want true for 1000 remaining ledgers below 7d")
			}
		}
	}
	if !found {
		t.Fatalf("no ttl record in output:\n%s", stdout)
	}
}

func TestTTLWarningFlagsRejectInvalidValues(t *testing.T) {
	for _, args := range [][]string{
		{"storage", "--from", "1000", "--ttl-warning-ledgers", "soon"},
		{"storage", "--from", "1000", "--ttl-warning-persistent-ledgers", "7x"},
		{"storage", "--from", "1000", "--ttl-warning-temporary-ledgers", "-5s"},
		{"contracts", "--watch", "CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3", "--ttl-warning-ledgers", "soon"},
	} {
		_, _, err := run(t, args...)
		if err == nil {
			t.Errorf("%v: error = nil, want a validation failure", args)
		}
		if err != nil && !strings.Contains(err.Error(), "--ttl-warning") {
			t.Errorf("%v: error = %v, want it to name the flag", args, err)
		}
	}
}
