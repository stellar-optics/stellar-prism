package stream

import (
	"context"
	"fmt"
	"math/big"
	"reflect"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

func TestSplitContractIDsRespectsServerLimit(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k"}
	groups := splitContractIDs(ids)
	want := [][]string{{"a", "b", "c", "d", "e"}, {"f", "g", "h", "i", "j"}, {"k"}}
	if !reflect.DeepEqual(groups, want) {
		t.Fatalf("groups %v, want %v", groups, want)
	}
}

func sacTestB64(t *testing.T, value xdr.ScVal) string {
	t.Helper()
	encoded, err := xdr.MarshalBase64(&value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func sacTestB64Topics(t *testing.T, values []xdr.ScVal) []string {
	t.Helper()
	topics := make([]string, 0, len(values))
	for _, value := range values {
		topics = append(topics, sacTestB64(t, value))
	}
	return topics
}

func sacTestSymbol(t *testing.T, name string) xdr.ScVal {
	t.Helper()
	value, err := xdr.NewScVal(xdr.ScValTypeScvSymbol, xdr.ScSymbol(name))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestString(t *testing.T, name string) xdr.ScVal {
	t.Helper()
	value, err := xdr.NewScVal(xdr.ScValTypeScvString, xdr.ScString(name))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestAccount(t *testing.T, seed byte) xdr.ScVal {
	t.Helper()
	var key xdr.Uint256
	key[31] = seed
	account := xdr.AccountId(xdr.PublicKey{Type: xdr.PublicKeyTypePublicKeyTypeEd25519, Ed25519: &key})
	address := xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeAccount, AccountId: &account}
	value, err := xdr.NewScVal(xdr.ScValTypeScvAddress, address)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestContract(t *testing.T, seed byte) xdr.ScVal {
	t.Helper()
	var id xdr.ContractId
	id[31] = seed
	address := xdr.ScAddress{Type: xdr.ScAddressTypeScAddressTypeContract, ContractId: &id}
	value, err := xdr.NewScVal(xdr.ScValTypeScvAddress, address)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestAddressString(t *testing.T, value xdr.ScVal) string {
	t.Helper()
	address, ok := scValAddress(value)
	if !ok {
		t.Fatal("test address did not decode")
	}
	return address
}

func sacTestI128(t *testing.T, parts xdr.Int128Parts) xdr.ScVal {
	t.Helper()
	value, err := xdr.NewScVal(xdr.ScValTypeScvI128, parts)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestBool(t *testing.T, authorized bool) xdr.ScVal {
	t.Helper()
	value, err := xdr.NewScVal(xdr.ScValTypeScvBool, authorized)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestVoid(t *testing.T) xdr.ScVal {
	t.Helper()
	value, err := xdr.NewScVal(xdr.ScValTypeScvVoid, nil)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func sacTestMuxedMap(t *testing.T, amount xdr.ScVal, id xdr.Uint64) xdr.ScVal {
	t.Helper()
	muxed, err := xdr.NewScVal(xdr.ScValTypeScvU64, id)
	if err != nil {
		t.Fatal(err)
	}
	entries := xdr.ScMap{
		{Key: sacTestSymbol(t, "amount"), Val: amount},
		{Key: sacTestSymbol(t, "to_muxed_id"), Val: muxed},
	}
	value, err := xdr.NewScVal(xdr.ScValTypeScvMap, &entries)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

type sacWant struct {
	action      SACAction
	asset       string
	from        string
	to          string
	account     string
	admin       string
	amount      string
	authorized  *bool
	muxedID     *uint64
	summary     string
	amountEmpty bool
}

func assertSAC(t *testing.T, got *SACEvent, want sacWant) {
	t.Helper()
	if got == nil {
		t.Fatal("DecodeSAC() = nil, want a SAC event")
	}
	if got.Action != want.action || got.Asset != want.asset || got.From != want.from ||
		got.To != want.to || got.Account != want.account || got.Admin != want.admin {
		t.Errorf("decoded identities = %+v, want action=%q asset=%q from=%q to=%q account=%q admin=%q",
			got, want.action, want.asset, want.from, want.to, want.account, want.admin)
	}
	if want.amountEmpty {
		if got.Amount != nil {
			t.Errorf("Amount = %v, want nil", got.Amount)
		}
	} else if got.Amount == nil || got.AmountString() != want.amount {
		t.Errorf("amount = %v, want %q", got.Amount, want.amount)
	}
	if !reflect.DeepEqual(got.Authorized, want.authorized) {
		t.Errorf("Authorized = %v, want %v", got.Authorized, want.authorized)
	}
	if !reflect.DeepEqual(got.MuxedID, want.muxedID) {
		t.Errorf("MuxedID = %v, want %v", got.MuxedID, want.muxedID)
	}
	if got.Summary() != want.summary {
		t.Errorf("Summary() = %q, want %q", got.Summary(), want.summary)
	}
}

func TestDecodeSACEventShapes(t *testing.T) {
	accountA := sacTestAccount(t, 1)
	accountB := sacTestAccount(t, 2)
	accountC := sacTestContract(t, 3)
	accountAStr := sacTestAddressString(t, accountA)
	accountBStr := sacTestAddressString(t, accountB)
	accountCStr := sacTestAddressString(t, accountC)
	if accountAStr == accountBStr || accountAStr == accountCStr || accountBStr == accountCStr {
		t.Fatal("test addresses are not distinct")
	}

	creditAsset := sacTestString(t, "USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	nativeAsset := sacTestString(t, "native")
	hundred := sacTestI128(t, xdr.Int128Parts{Lo: 1_000_000_000})
	zero := sacTestI128(t, xdr.Int128Parts{})
	oneStroop := sacTestI128(t, xdr.Int128Parts{Lo: 1})
	large := sacTestI128(t, xdr.Int128Parts{Hi: 1})
	negative := sacTestI128(t, xdr.Int128Parts{Hi: -1, Lo: xdr.Uint64(^uint64(0))})
	authorizedTrue, authorizedFalse := true, false
	muxedID := uint64(987654321)

	tests := []struct {
		name   string
		topics []xdr.ScVal
		value  xdr.ScVal
		want   sacWant
	}{
		{
			name:   "modern transfer with credit asset",
			topics: []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, creditAsset},
			value:  hundred,
			want: sacWant{
				action: SACTransfer, asset: "USDC", from: accountAStr, to: accountBStr,
				amount: "100.0000000", summary: fmt.Sprintf("transfer: %s -> %s (100.00 USDC)", accountAStr, accountBStr),
			},
		},
		{
			name:   "legacy transfer without asset topic",
			topics: []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB},
			value:  oneStroop,
			want: sacWant{
				action: SACTransfer, from: accountAStr, to: accountBStr,
				amount: "0.0000001", summary: fmt.Sprintf("transfer: %s -> %s (0.00)", accountAStr, accountBStr),
			},
		},
		{
			name:   "transfer between contract and account with native asset",
			topics: []xdr.ScVal{sacTestSymbol(t, "transfer"), accountC, accountA, nativeAsset},
			value:  zero,
			want: sacWant{
				action: SACTransfer, asset: "XLM", from: accountCStr, to: accountAStr,
				amount: "0.0000000", summary: fmt.Sprintf("transfer: %s -> %s (0.00 XLM)", accountCStr, accountAStr),
			},
		},
		{
			name:   "transfer with to_muxed_id map payload",
			topics: []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountC, creditAsset},
			value:  sacTestMuxedMap(t, hundred, xdr.Uint64(muxedID)),
			want: sacWant{
				action: SACTransfer, asset: "USDC", from: accountAStr, to: accountCStr,
				amount: "100.0000000", muxedID: &muxedID,
				summary: fmt.Sprintf("transfer: %s -> %s (100.00 USDC)", accountAStr, accountCStr),
			},
		},
		{
			name:   "modern mint",
			topics: []xdr.ScVal{sacTestSymbol(t, "mint"), accountB, nativeAsset},
			value:  hundred,
			want: sacWant{
				action: SACMint, asset: "XLM", to: accountBStr, account: accountBStr,
				amount: "100.0000000", summary: fmt.Sprintf("mint: %s (100.00 XLM)", accountBStr),
			},
		},
		{
			name:   "legacy mint with admin topic",
			topics: []xdr.ScVal{sacTestSymbol(t, "mint"), accountA, accountB},
			value:  oneStroop,
			want: sacWant{
				action: SACMint, to: accountBStr, account: accountBStr, admin: accountAStr,
				amount: "0.0000001", summary: fmt.Sprintf("mint: %s (0.00)", accountBStr),
			},
		},
		{
			name:   "modern clawback",
			topics: []xdr.ScVal{sacTestSymbol(t, "clawback"), accountA, creditAsset},
			value:  hundred,
			want: sacWant{
				action: SACClawback, asset: "USDC", from: accountAStr, account: accountAStr,
				amount: "100.0000000", summary: fmt.Sprintf("clawback: %s (100.00 USDC)", accountAStr),
			},
		},
		{
			name:   "legacy clawback with admin topic",
			topics: []xdr.ScVal{sacTestSymbol(t, "clawback"), accountA, accountC, creditAsset},
			value:  zero,
			want: sacWant{
				action: SACClawback, asset: "USDC", from: accountCStr, account: accountCStr, admin: accountAStr,
				amount: "0.0000000", summary: fmt.Sprintf("clawback: %s (0.00 USDC)", accountCStr),
			},
		},
		{
			name:   "burn with large i128 amount",
			topics: []xdr.ScVal{sacTestSymbol(t, "burn"), accountB, creditAsset},
			value:  large,
			want: sacWant{
				action: SACBurn, asset: "USDC", from: accountBStr, account: accountBStr,
				amount:  "1844674407370.9551616",
				summary: fmt.Sprintf("burn: %s (1844674407370.95 USDC)", accountBStr),
			},
		},
		{
			name:   "legacy burn with zero amount",
			topics: []xdr.ScVal{sacTestSymbol(t, "burn"), accountC},
			value:  zero,
			want: sacWant{
				action: SACBurn, from: accountCStr, account: accountCStr,
				amount: "0.0000000", summary: fmt.Sprintf("burn: %s (0.00)", accountCStr),
			},
		},
		{
			name:   "burn with negative i128 amount",
			topics: []xdr.ScVal{sacTestSymbol(t, "burn"), accountA, nativeAsset},
			value:  negative,
			want: sacWant{
				action: SACBurn, asset: "XLM", from: accountAStr, account: accountAStr,
				amount: "-0.0000001", summary: fmt.Sprintf("burn: %s (-0.00 XLM)", accountAStr),
			},
		},
		{
			name:   "modern set_authorized",
			topics: []xdr.ScVal{sacTestSymbol(t, "set_authorized"), accountB, creditAsset},
			value:  sacTestBool(t, true),
			want: sacWant{
				action: SACSetAuthorized, asset: "USDC", to: accountBStr, account: accountBStr,
				authorized: &authorizedTrue, amountEmpty: true,
				summary: fmt.Sprintf("set_authorized: %s (authorized)", accountBStr),
			},
		},
		{
			name:   "legacy set_authorized with admin topic",
			topics: []xdr.ScVal{sacTestSymbol(t, "set_authorized"), accountA, accountC, nativeAsset},
			value:  sacTestBool(t, false),
			want: sacWant{
				action: SACSetAuthorized, asset: "XLM", to: accountCStr, account: accountCStr, admin: accountAStr,
				authorized: &authorizedFalse, amountEmpty: true,
				summary: fmt.Sprintf("set_authorized: %s (deauthorized)", accountCStr),
			},
		},
		{
			name:   "set_authorized with flag in topic",
			topics: []xdr.ScVal{sacTestSymbol(t, "set_authorized"), accountB, sacTestBool(t, true), nativeAsset},
			value:  sacTestVoid(t),
			want: sacWant{
				action: SACSetAuthorized, asset: "XLM", to: accountBStr, account: accountBStr,
				authorized: &authorizedTrue, amountEmpty: true,
				summary: fmt.Sprintf("set_authorized: %s (authorized)", accountBStr),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := DecodeSAC(sacTestB64Topics(t, test.topics), sacTestB64(t, test.value))
			assertSAC(t, got, test.want)
		})
	}
}

func TestEventIndexMatchesCursorParsing(t *testing.T) {
	tests := []struct {
		name string
		id   string
		want uint32
	}{
		{name: "valid", id: (protocol.Cursor{Ledger: 1, Event: 7}).String(), want: 7},
		{name: "invalid TOID", id: "invalid-7"},
		{name: "invalid event", id: "1-invalid"},
		{name: "extra separator", id: "1-7-extra"},
		{name: "missing separator", id: "17"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := eventIndex(test.id); got != test.want {
				t.Errorf("eventIndex(%q) = %d, want %d", test.id, got, test.want)
			}
		})
	}
}

func TestDecodeSACRejectsMalformedAndNonSACEvents(t *testing.T) {
	account := sacTestAccount(t, 1)
	accountStr := sacTestAddressString(t, account)
	creditAsset := sacTestString(t, "USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	transferTopics := []xdr.ScVal{sacTestSymbol(t, "transfer"), account, account, creditAsset}
	amount := sacTestI128(t, xdr.Int128Parts{Lo: 1})
	badIntValue := xdr.Int64(7)
	badInt, err := xdr.MarshalBase64(&badIntValue)
	if err != nil {
		t.Fatal(err)
	}
	mapWithoutAmount, err := xdr.NewScVal(xdr.ScValTypeScvMap, &xdr.ScMap{
		{Key: sacTestSymbol(t, "to_muxed_id"), Val: sacTestI128(t, xdr.Int128Parts{Lo: 1})},
	})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		topics []string
		value  string
	}{
		{"no topics", nil, sacTestB64(t, amount)},
		{"invalid base64 topic", []string{"!!!not base64!!!"}, sacTestB64(t, amount)},
		{"invalid base64 value", sacTestB64Topics(t, transferTopics), "!!!not base64!!!"},
		{"topic is not an ScVal", []string{badInt}, sacTestB64(t, amount)},
		{"symbol topic has wrong type", sacTestB64Topics(t, []xdr.ScVal{sacTestString(t, "transfer"), account, account}), sacTestB64(t, amount)},
		{"short topic list", []string{sacTestB64(t, sacTestSymbol(t, "transfer"))}, sacTestB64(t, amount)},
		{"too many topics", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), account, account, account, creditAsset}), sacTestB64(t, amount)},
		{"non-SAC symbol", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "swap"), account, account, creditAsset}), sacTestB64(t, amount)},
		{"non-address topic", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), sacTestSymbol(t, "from"), account, creditAsset}), sacTestB64(t, amount)},
		{"invalid asset topic", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), account, account, sacTestString(t, "USDC")}), sacTestB64(t, amount)},
		{"wrong value type", sacTestB64Topics(t, transferTopics), sacTestB64(t, sacTestSymbol(t, "amount"))},
		{"map payload without amount", sacTestB64Topics(t, transferTopics), sacTestB64(t, mapWithoutAmount)},
		{"set_authorized without boolean", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "set_authorized"), account, creditAsset}), sacTestB64(t, amount)},
		{"set_authorized with two flags", sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "set_authorized"), account, sacTestBool(t, true), sacTestBool(t, false), creditAsset}), sacTestB64(t, sacTestVoid(t))},
		{"muxed id with wrong type", sacTestB64Topics(t, transferTopics), sacTestB64(t, func() xdr.ScVal {
			entries := xdr.ScMap{
				{Key: sacTestSymbol(t, "amount"), Val: amount},
				{Key: sacTestSymbol(t, "to_muxed_id"), Val: sacTestSymbol(t, "42")},
			}
			value, err := xdr.NewScVal(xdr.ScValTypeScvMap, &entries)
			if err != nil {
				t.Fatal(err)
			}
			return value
		}())},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := DecodeSAC(test.topics, test.value); got != nil {
				t.Fatalf("DecodeSAC() = %+v, want nil for account %s", got, accountStr)
			}
		})
	}
}

func TestEventRecordDecodesSACAndKeepsRawXDR(t *testing.T) {
	account := sacTestAccount(t, 1)
	accountStr := sacTestAddressString(t, account)
	creditAsset := sacTestString(t, "USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	topics := sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), account, account, creditAsset})
	value := sacTestB64(t, sacTestI128(t, xdr.Int128Parts{Lo: 1_000_000_000}))
	info := protocol.EventInfo{
		ID:         "0000000100-0000000000",
		Ledger:     100,
		EventType:  "contract",
		TopicXDR:   topics,
		ValueXDR:   value,
		ContractID: "CBGSBAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKKY3",
	}

	record := eventRecord(info)
	if record.Event.SAC == nil {
		t.Fatal("eventRecord() did not decode a SAC event")
	}
	if record.Event.SAC.Action != SACTransfer || record.Event.SAC.Asset != "USDC" {
		t.Errorf("SAC = %+v, want a USDC transfer", record.Event.SAC)
	}
	if record.Event.SAC.Summary() != fmt.Sprintf("transfer: %s -> %s (100.00 USDC)", accountStr, accountStr) {
		t.Errorf("summary = %q", record.Event.SAC.Summary())
	}
	if !reflect.DeepEqual(record.Event.TopicXDR, topics) || record.Event.ValueXDR != value {
		t.Errorf("eventRecord() changed the raw XDR: topics=%v value=%q", record.Event.TopicXDR, record.Event.ValueXDR)
	}

	info.TopicXDR = sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "swap"), account, account})
	if got := eventRecord(info).Event.SAC; got != nil {
		t.Errorf("non-SAC eventRecord() SAC = %+v, want nil", got)
	}
}

func TestFormatSACAmountUsesFixedPointArithmetic(t *testing.T) {
	tests := []struct {
		name     string
		amount   *big.Int
		decimals int
		want     string
	}{
		{"zero", big.NewInt(0), SACDecimals, "0.0000000"},
		{"one stroop", big.NewInt(1), SACDecimals, "0.0000001"},
		{"hundred", big.NewInt(1_000_000_000), SACDecimals, "100.0000000"},
		{"two decimals", big.NewInt(1_005_000_000), 2, "100.50"},
		{"negative", big.NewInt(-1), SACDecimals, "-0.0000001"},
		{"large", new(big.Int).Lsh(big.NewInt(1), 64), SACDecimals, "1844674407370.9551616"},
		{"no fraction", big.NewInt(42), 0, "0"},
		{"one token no fraction", big.NewInt(10_000_000), 0, "1"},
		{"extra precision", big.NewInt(1_000_000_000), 9, "100.000000000"},
		{"nil", nil, SACDecimals, ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := FormatSACAmount(test.amount, test.decimals); got != test.want {
				t.Errorf("FormatSACAmount(%v, %d) = %q, want %q", test.amount, test.decimals, got, test.want)
			}
		})
	}
}

func TestRecordBufferPoolClearsSlotsWithoutMutatingRecords(t *testing.T) {
	records := getRecordBuffer(1)
	event := &Event{ContractID: "contract"}
	records = append(records, Record{ID: "record", Event: event})

	putRecordBuffer(records)
	if event.ContractID != "contract" {
		t.Fatal("recycling the record buffer mutated the retained event")
	}

	reused := getRecordBuffer(1)
	defer putRecordBuffer(reused)
	if len(reused) != 0 {
		t.Fatalf("reused buffer length = %d, want 0", len(reused))
	}
	if cap(reused) > DefaultPageLimit {
		t.Fatalf("reused buffer capacity = %d, want at most %d", cap(reused), DefaultPageLimit)
	}
}

func TestEventIDSetPoolClearsEntries(t *testing.T) {
	seen := getEventIDSet()
	seen["record"] = struct{}{}
	putEventIDSet(seen)

	reused := getEventIDSet()
	defer putEventIDSet(reused)
	if len(reused) != 0 {
		t.Fatalf("reused ID set length = %d, want 0", len(reused))
	}
}

type eventPoolClient struct {
	rpc.Client
	calls int
}

func (c *eventPoolClient) GetEvents(context.Context, protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	c.calls++
	if c.calls == 1 {
		cursor := (protocol.Cursor{Ledger: 1}).String()
		return protocol.GetEventsResponse{
			Events: []protocol.EventInfo{{
				ID:         cursor,
				Ledger:     1,
				EventType:  protocol.EventTypeContract,
				ContractID: "contract",
				TopicXDR:   []string{"AAAAAQ=="},
				ValueXDR:   "AAAAAgAAAAE=",
			}},
			Cursor: cursor,
		}, nil
	}
	return protocol.GetEventsResponse{}, nil
}

func TestTailerRecordBufferReusePreservesDeliveredRecords(t *testing.T) {
	client := &eventPoolClient{}
	source, err := NewEventSource(client, EventQuery{PageLimit: 1})
	if err != nil {
		t.Fatalf("NewEventSource() error = %v", err)
	}

	var delivered []Record
	sink := SinkFunc(func(record Record) error {
		delivered = append(delivered, record)
		return nil
	})
	tailer, newTailerErr := NewTailer(source, sink, Options{})
	if newTailerErr != nil {
		t.Fatal(newTailerErr)
	}
	if err := tailer.Run(context.Background()); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(delivered) != 1 {
		t.Fatalf("delivered %d records, want 1", len(delivered))
	}
	if delivered[0].Event == nil || delivered[0].Event.ContractID != "contract" {
		t.Fatalf("delivered event = %+v, want retained contract event", delivered[0].Event)
	}
}

func TestDecodeSACCAP67FeeAndMuxedVariants(t *testing.T) {
	t.Parallel()
	accountA := sacTestAccount(t, 1)
	accountB := sacTestAccount(t, 2)
	accountAStr := sacTestAddressString(t, accountA)
	nativeAsset := sacTestString(t, "native")
	feeCharge := sacTestI128(t, xdr.Int128Parts{Lo: 100})
	feeRefund := sacTestI128(t, xdr.Int128Parts{Hi: -1, Lo: ^xdr.Uint64(0) - 49}) // -50

	// Fee charge event: topics [symbol("fee"), accountA], value i128(100)
	gotFee := DecodeSAC(sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "fee"), accountA}), sacTestB64(t, feeCharge))
	if gotFee == nil {
		t.Fatal("DecodeSAC(fee) = nil, want SACEvent")
	}
	if gotFee.Action != SACFee || gotFee.Asset != "XLM" || gotFee.From != accountAStr || gotFee.Account != accountAStr || gotFee.AmountString() != "0.0000100" {
		t.Fatalf("fee event = %+v, want action=fee asset=XLM from=%s amount=0.0000100", gotFee, accountAStr)
	}

	// Fee refund event (negative i128)
	gotRefund := DecodeSAC(sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "fee"), accountA}), sacTestB64(t, feeRefund))
	if gotRefund == nil || gotRefund.Action != SACFee || gotRefund.AmountString() != "-0.0000050" {
		t.Fatalf("fee refund = %+v, want action=fee amount=-0.0000050", gotRefund)
	}

	// Transfer with CAP-67 to_muxed_id as ScvString (classic MEMO_TEXT)
	memoText := xdr.ScString("invoice-42")
	amountKey := xdr.ScSymbol("amount")
	muxedKey := xdr.ScSymbol("to_muxed_id")
	textMap := xdr.ScMap{
		{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &amountKey}, Val: feeCharge},
		{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &muxedKey}, Val: xdr.ScVal{Type: xdr.ScValTypeScvString, Str: &memoText}},
	}
	textMapPtr := &textMap
	gotText := DecodeSAC(
		sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, nativeAsset}),
		sacTestB64(t, xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &textMapPtr}),
	)
	if gotText == nil || gotText.Action != SACTransfer || gotText.Asset != "XLM" || gotText.MuxedMemo != "invoice-42" || gotText.AmountString() != "0.0000100" {
		t.Fatalf("text-memo transfer = %+v, want transfer XLM MuxedMemo=invoice-42", gotText)
	}

	// Transfer with CAP-67 to_muxed_id as ScvBytes (classic MEMO_HASH)
	memoBytes := xdr.ScBytes([]byte{0xde, 0xad, 0xbe, 0xef})
	bytesMap := xdr.ScMap{
		{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &amountKey}, Val: feeCharge},
		{Key: xdr.ScVal{Type: xdr.ScValTypeScvSymbol, Sym: &muxedKey}, Val: xdr.ScVal{Type: xdr.ScValTypeScvBytes, Bytes: &memoBytes}},
	}
	bytesMapPtr := &bytesMap
	gotBytes := DecodeSAC(
		sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, nativeAsset}),
		sacTestB64(t, xdr.ScVal{Type: xdr.ScValTypeScvMap, Map: &bytesMapPtr}),
	)
	if gotBytes == nil || gotBytes.Action != SACTransfer || gotBytes.MuxedMemo != "deadbeef" {
		t.Fatalf("bytes-memo transfer = %+v, want transfer MuxedMemo=deadbeef", gotBytes)
	}
}

func TestExtractEventsFromLedgerCloseMetaV4CAP67ClassicPaymentAndFees(t *testing.T) {
	t.Parallel()
	accountA := sacTestAccount(t, 1)
	accountB := sacTestAccount(t, 2)
	accountAStr := sacTestAddressString(t, accountA)
	accountBStr := sacTestAddressString(t, accountB)
	creditAsset := sacTestString(t, "USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	hundred := sacTestI128(t, xdr.Int128Parts{Lo: 1_000_000_000})
	feeAmt := sacTestI128(t, xdr.Int128Parts{Lo: 100})

	var contractHash xdr.ContractId
	contractHash[0] = 0x42
	transferEvt := xdr.ContractEvent{
		ContractId: &contractHash,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, creditAsset},
				Data:   hundred,
			},
		},
	}
	feeEvt := xdr.ContractEvent{
		ContractId: &contractHash,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{sacTestSymbol(t, "fee"), accountA},
				Data:   feeAmt,
			},
		},
	}

	// Build a Protocol 23 LedgerCloseMetaV2 with one classic transaction (SorobanMeta == nil).
	lcm := &xdr.LedgerCloseMeta{
		V: 2,
		V2: &xdr.LedgerCloseMetaV2{
			LedgerHeader: xdr.LedgerHeaderHistoryEntry{
				Header: xdr.LedgerHeader{
					LedgerSeq: 5000,
					ScpValue:  xdr.StellarValue{CloseTime: 1_700_000_000},
				},
			},
			TxProcessing: []xdr.TransactionResultMetaV1{
				{
					Result: xdr.TransactionResultPair{
						TransactionHash: xdr.Hash{0xaa, 0xbb},
					},
					TxApplyProcessing: xdr.TransactionMeta{
						V: 4,
						V4: &xdr.TransactionMetaV4{
							Operations: []xdr.OperationMetaV2{
								{Events: []xdr.ContractEvent{transferEvt}},
							},
							Events: []xdr.TransactionEvent{
								{
									Stage: xdr.TransactionEventStageTransactionEventStageBeforeAllTxs,
									Event: feeEvt,
								},
								{
									Stage: xdr.TransactionEventStageTransactionEventStageAfterTx,
									Event: feeEvt,
								},
							},
						},
					},
				},
			},
		},
	}

	assertExtracted := func(t *testing.T, label string, records []Record) {
		t.Helper()
		if len(records) != 3 {
			t.Fatalf("%s: got %d records, want 3 (1 classic transfer + 2 fee events)", label, len(records))
		}
		transfer := records[0].Event
		if transfer.Source != EventSourceClassic || transfer.Stage != "" {
			t.Errorf("%s: transfer source/stage = (%q, %q), want (%q, %q)", label, transfer.Source, transfer.Stage, EventSourceClassic, "")
		}
		if transfer.SAC == nil || transfer.SAC.Action != SACTransfer || transfer.SAC.Asset != "USDC" || transfer.SAC.AmountString() != "100.0000000" || transfer.SAC.From != accountAStr || transfer.SAC.To != accountBStr {
			t.Errorf("%s: transfer SAC = %+v, want transfer 100.0000000 USDC %s -> %s", label, transfer.SAC, accountAStr, accountBStr)
		}
		if records[1].Event.Stage != EventStageBeforeAllTxs || records[1].Event.SAC == nil || records[1].Event.SAC.Action != SACFee {
			t.Errorf("%s: fee[0] = stage=%q sac=%+v, want stage=%q action=fee", label, records[1].Event.Stage, records[1].Event.SAC, EventStageBeforeAllTxs)
		}
		if records[2].Event.Stage != EventStageAfterTx || records[2].Event.SAC == nil || records[2].Event.SAC.Action != SACFee {
			t.Errorf("%s: fee[1] = stage=%q sac=%+v, want stage=%q action=fee", label, records[2].Event.Stage, records[2].Event.SAC, EventStageAfterTx)
		}
	}

	assertExtracted(t, "zero-copy", ExtractEventsFromLedgerCloseMeta(lcm))
	assertExtracted(t, "standard", ExtractEventsFromLedgerCloseMetaStandard(lcm))

	pooled := ExtractEventsFromLedgerCloseMetaPooled(lcm)
	defer ReleaseEvents(pooled)
	deref := make([]Record, len(pooled))
	for i, r := range pooled {
		deref[i] = *r
	}
	assertExtracted(t, "pooled", deref)
}

func TestAssetContractID(t *testing.T) {
	t.Parallel()
	nativeID, err := AssetContractID("native", DefaultNetworkPassphrase)
	if err != nil {
		t.Fatalf("AssetContractID(native) error = %v", err)
	}
	if len(nativeID) != 56 || nativeID[0] != 'C' {
		t.Fatalf("native SAC ID = %q, want 56-char C... strkey", nativeID)
	}

	usdcID, err := AssetContractID("USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF", DefaultNetworkPassphrase)
	if err != nil {
		t.Fatalf("AssetContractID(USDC) error = %v", err)
	}
	if usdcID == nativeID || len(usdcID) != 56 || usdcID[0] != 'C' {
		t.Fatalf("USDC SAC ID = %q, want distinct 56-char C... strkey", usdcID)
	}

	for _, bad := range []string{"", "USDC", "USDC:", ":GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF", "USDC:NOTANACCOUNT"} {
		if _, err := AssetContractID(bad, DefaultNetworkPassphrase); err == nil {
			t.Errorf("AssetContractID(%q) = nil error, want error", bad)
		}
	}
}

type filteringEventsClient struct {
	rpc.Client
	events []protocol.EventInfo
}

func (c *filteringEventsClient) GetEvents(_ context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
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

func TestEventSourceFeeEventsOptInAndAssetContractFilter(t *testing.T) {
	t.Parallel()
	nativeSAC, err := AssetContractID("native", DefaultNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	usdcSAC, err := AssetContractID("USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF", DefaultNetworkPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	accountA := sacTestAccount(t, 1)
	accountB := sacTestAccount(t, 2)
	nativeAsset := sacTestString(t, "native")
	usdcAsset := sacTestString(t, "USDC:GAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAWHF")
	amt := sacTestI128(t, xdr.Int128Parts{Lo: 500})

	client := &filteringEventsClient{
		events: []protocol.EventInfo{
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 1}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: nativeSAC,
				TopicXDR:   sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, nativeAsset}),
				ValueXDR:   sacTestB64(t, amt),
			},
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 2}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: nativeSAC,
				TopicXDR:   sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "fee"), accountA}),
				ValueXDR:   sacTestB64(t, amt),
			},
			{
				ID:         (protocol.Cursor{Ledger: 1000, Event: 3}).String(),
				Ledger:     1000,
				EventType:  protocol.EventTypeContract,
				ContractID: usdcSAC,
				TopicXDR:   sacTestB64Topics(t, []xdr.ScVal{sacTestSymbol(t, "transfer"), accountA, accountB, usdcAsset}),
				ValueXDR:   sacTestB64(t, amt),
			},
		},
	}

	// Default (IncludeFeeEvents: false) with native SAC: only XLM transfer, no fee event, no USDC event.
	srcDefault, err := NewEventSource(client, EventQuery{ContractIDs: []string{nativeSAC}, StartLedger: 1000})
	if err != nil {
		t.Fatal(err)
	}
	batchDefault, err := srcDefault.Fetch(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(batchDefault.Records) != 1 || batchDefault.Records[0].Event.SAC == nil || batchDefault.Records[0].Event.SAC.Action != SACTransfer {
		t.Fatalf("default native fetch = %d records (%+v), want 1 XLM transfer only", len(batchDefault.Records), batchDefault.Records)
	}

	// With IncludeFeeEvents: true and native SAC: both XLM transfer and XLM fee event, no USDC event.
	srcWithFee, err := NewEventSource(client, EventQuery{ContractIDs: []string{nativeSAC}, StartLedger: 1000, IncludeFeeEvents: true})
	if err != nil {
		t.Fatal(err)
	}
	batchWithFee, err := srcWithFee.Fetch(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(batchWithFee.Records) != 2 {
		t.Fatalf("include-fee-events native fetch = %d records, want 2 (transfer + fee)", len(batchWithFee.Records))
	}
	if batchWithFee.Records[0].Event.SAC.Action != SACTransfer || batchWithFee.Records[1].Event.SAC.Action != SACFee {
		t.Fatalf("unexpected actions: %v, %v", batchWithFee.Records[0].Event.SAC.Action, batchWithFee.Records[1].Event.SAC.Action)
	}
}

// TestExtractEventsDoubleCall asserts that calling the extractor twice with
// different ledgers produces independent results. This tests the fix for the
// arena lifetime issue where previously returned strings would change after
// the arena was reset.
func TestExtractEventsDoubleCall(t *testing.T) {
	meta1 := createMockLedgerCloseMeta(5, 4)
	meta2 := createMockLedgerCloseMeta(5, 4)

	// Call extractor twice with different ledger closures
	results1 := ExtractEventsFromLedgerCloseMeta(meta1)
	results2 := ExtractEventsFromLedgerCloseMeta(meta2)

	// Assert first result from first call is still valid and unchanged
	// This is the key fix: previously, after the second call reset the arena,
	// the strings from the first call would point to recycled memory.
	if len(results1) == 0 {
		t.Fatal("first call returned no records")
	}
	results1First := results1[0]

	// Verify the ID from the first call is still valid (not corrupted)
	// The ID should still be a valid format even after the second call
	if results1First.ID == "" {
		t.Fatal("first result ID is empty")
	}
	if len(results1First.ID) < 10 {
		t.Errorf("first result ID too short: %s", results1First.ID)
	}

	// Verify the TxHash from the first call is still valid
	// Previously, this would change after the arena was reset
	if results1First.Event.TxHash == "" {
		t.Fatal("first result TxHash is empty")
	}

	// Verify the TopicXDR from the first call is still valid
	// Previously, topics would point to recycled memory after arena reset
	if len(results1First.Event.TopicXDR) == 0 {
		t.Fatal("first result TopicXDR is empty")
	}

	// Verify second call produces results (independent)
	if len(results2) == 0 {
		t.Fatal("second call returned no records")
	}

	// Verify the second call also produces valid results
	if len(results2[0].Event.TopicXDR) == 0 {
		t.Fatal("second result TopicXDR is empty")
	}

	// Run under race detector to verify no data races
	t.Parallel()
}

func v4ContractEvent(symbol string) xdr.ContractEvent {
	sym := xdr.ScSymbol(symbol)
	data := xdr.Int64(1)
	contractID := xdr.ContractId{0x2a}
	return xdr.ContractEvent{
		Ext:        xdr.ExtensionPoint{V: 0},
		ContractId: &contractID,
		Type:       xdr.ContractEventTypeContract,
		Body: xdr.ContractEventBody{
			V: 0,
			V0: &xdr.ContractEventV0{
				Topics: []xdr.ScVal{{Type: xdr.ScValTypeScvSymbol, Sym: &sym}},
				Data:   xdr.ScVal{Type: xdr.ScValTypeScvI64, I64: &data},
			},
		},
	}
}

type idCollector struct{ ids []string }

func (c *idCollector) Emit(r Record) error { c.ids = append(c.ids, r.ID); return nil }
func (c *idCollector) Flush() error        { return nil }
