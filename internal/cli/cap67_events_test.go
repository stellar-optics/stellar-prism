package cli

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type cap67FilterClient struct {
	rpc.Client
	events []protocol.EventInfo
}

func (c *cap67FilterClient) GetLatestLedger(context.Context) (protocol.GetLatestLedgerResponse, error) {
	return protocol.GetLatestLedgerResponse{Sequence: 1000}, nil
}

func (c *cap67FilterClient) GetEvents(_ context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	if req.Pagination != nil && req.Pagination.Cursor != nil {
		return protocol.GetEventsResponse{LatestLedger: 1000, OldestLedger: 1000}, nil
	}
	allowed := map[string]bool{}
	for _, f := range req.Filters {
		for _, id := range f.ContractIDs {
			allowed[id] = true
		}
	}
	var out []protocol.EventInfo
	for _, e := range c.events {
		if len(allowed) > 0 && !allowed[e.ContractID] {
			continue
		}
		out = append(out, e)
	}
	resp := protocol.GetEventsResponse{
		Events:       out,
		LatestLedger: 1000,
		OldestLedger: 1000,
	}
	if len(out) > 0 {
		resp.Cursor = out[len(out)-1].ID
	}
	return resp, nil
}

func mustScValB64(t *testing.T, v xdr.ScVal) string {
	t.Helper()
	s, err := xdr.MarshalBase64(v)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestEventsCLIAssetNativeAndIncludeFeeEvents(t *testing.T) {
	nativeSAC, err := stream.AssetContractID("native", stream.DefaultNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	usdcSAC, err := stream.AssetContractID("USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF", stream.DefaultNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}

	symTransfer := xdr.ScSymbol("transfer")
	symFee := xdr.ScSymbol("fee")
	acctKey := xdr.Uint256{1}
	acctID := xdr.AccountId{Type: xdr.PublicKeyTypePublicKeyTypeEd25519, Ed25519: &acctKey}
	addr := xdr.ScVal{Type: xdr.ScValTypeScvAddress, Address: &xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &acctID}}
	nativeStr := xdr.ScString("native")
	usdcStr := xdr.ScString("USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	amt := xdr.Int128Parts{Lo: 100}
	amtVal := xdr.ScVal{Type: xdr.ScValTypeScvI128, I128: &amt}

	client := &cap67FilterClient{
		events: []protocol.EventInfo{
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 1}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: nativeSAC,
				TopicXDR: []string{
					mustScValB64(t, xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &symTransfer}),
					mustScValB64(t, addr),
					mustScValB64(t, addr),
					mustScValB64(t, xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &nativeStr}),
				},
				ValueXDR: mustScValB64(t, amtVal),
			},
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 2}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: nativeSAC,
				TopicXDR: []string{
					mustScValB64(t, xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &symFee}),
					mustScValB64(t, addr),
				},
				ValueXDR: mustScValB64(t, amtVal),
			},
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 3}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: usdcSAC,
				TopicXDR: []string{
					mustScValB64(t, xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &symTransfer}),
					mustScValB64(t, addr),
					mustScValB64(t, addr),
					mustScValB64(t, xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &usdcStr}),
				},
				ValueXDR: mustScValB64(t, amtVal),
			},
		},
	}

	original := newClient
	newClient = func([]string, time.Duration, ...rpc.PoolOption) (rpc.Client, error) { return client, nil }
	t.Cleanup(func() { newClient = original })

	// Without --include-fee-events: only the XLM transfer is emitted.
	stdout, stderr, err := run(t, "events", "--from", "1000", "--asset", "native", "--json", "--raw")
	if err != nil {
		t.Fatalf("events --asset native error = %v\nstderr: %s", err, stderr)
	}
	lines := nonEmptyLines(stdout)
	if len(lines) != 1 {
		t.Fatalf("events --asset native emitted %d lines, want 1\n%s", len(lines), stdout)
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec["contract"] != nativeSAC {
		t.Fatalf("contract = %v, want %q", rec["contract"], nativeSAC)
	}

	// With --include-fee-events: both XLM transfer and fee event are emitted, USDC is excluded.
	stdout2, stderr2, err := run(t, "events", "--from", "1000", "--asset", "native", "--include-fee-events", "--json", "--raw")
	if err != nil {
		t.Fatalf("events --asset native --include-fee-events error = %v\nstderr: %s", err, stderr2)
	}
	lines2 := nonEmptyLines(stdout2)
	if len(lines2) != 2 {
		t.Fatalf("events --asset native --include-fee-events emitted %d lines, want 2\n%s", len(lines2), stdout2)
	}

	// Invalid --asset is rejected cleanly.
	if _, _, err := run(t, "events", "--from", "1000", "--asset", "BAD_ASSET"); err == nil {
		t.Fatal("expected error for invalid --asset, got nil")
	}
}
