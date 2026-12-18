package stream

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-xdr-lens/pkg/lens"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// MaxContractIDs, MaxTopicFilters and MaxTopicSegments mirror the server's
// documented limits. They are enforced here so an over-long filter fails with
// a clear local message instead of a generic RPC rejection.
const (
	MaxContractIDs   = protocol.MaxContractIDsLimit
	MaxTopicFilters  = protocol.MaxTopicsLimit
	MaxTopicSegments = protocol.MaxTopicCount
)

// DefaultPageLimit is the page size requested from the server. Larger pages
// mean fewer round trips when backfilling.
const DefaultPageLimit = 200

// EventQuery describes which events to stream.
type EventQuery struct {
	// ContractIDs restricts the stream to these contracts. At most
	// MaxContractIDs are allowed by the server.
	ContractIDs []string
	// Watchlist, when set, supplies a live contract set and may contain more
	// addresses than the RPC's per-request limit.
	Watchlist ContractWatchlist
	// Topics are server-side topic filters. Each is a comma-separated list of
	// base64 ScVal segments, where "*" matches exactly one segment and "**"
	// matches zero or more and must come last.
	Topics []string
	// EventTypes restricts to "contract", "system" or "diagnostic". Empty
	// means all types.
	EventTypes []string
	// StartLedger is where a fresh stream begins. Zero means start from the
	// server's newest ledger.
	StartLedger uint32
	// PageLimit is the page size to request.
	PageLimit uint
	// IncludeFeeEvents enables CAP-67 transaction-level fee events. They are
	// filtered out by default so asset streams focus on value transfers unless
	// explicitly requested.
	IncludeFeeEvents bool

	// topics holds the parsed form of Topics, built once by NewEventSource so
	// that a malformed filter fails at construction rather than on every poll.
	topics []protocol.TopicFilter
}

// Validate checks the query against the server's documented limits so that
// mistakes surface before a request is made.
func (q EventQuery) Validate() error {
	if len(q.ContractIDs) > MaxContractIDs {
		return fmt.Errorf("at most %d contract IDs may be given, got %d", MaxContractIDs, len(q.ContractIDs))
	}
	if len(q.Topics) > MaxTopicFilters {
		return fmt.Errorf("at most %d topic filters may be given, got %d", MaxTopicFilters, len(q.Topics))
	}
	for _, t := range q.Topics {
		segs := strings.Split(t, ",")
		if len(segs) == 0 || t == "" {
			return fmt.Errorf("empty topic filter")
		}
		if len(segs) > MaxTopicSegments+1 { // +1 allows a trailing "**"
			return fmt.Errorf(
				"topic filter %q has %d segments; at most %d are allowed (plus a trailing \"**\")",
				t, len(segs), MaxTopicSegments)
		}
		for i, s := range segs {
			if s == protocol.WildCardZeroOrMore && i != len(segs)-1 {
				return fmt.Errorf("in topic filter %q, %q must be the last segment", t, protocol.WildCardZeroOrMore)
			}
		}
	}
	for _, et := range q.EventTypes {
		switch et {
		case protocol.EventTypeContract, protocol.EventTypeSystem, protocol.EventTypeDiagnostic:
		default:
			return fmt.Errorf(
				"unknown event type %q; expected one of contract, system, diagnostic", et)
		}
	}
	return nil
}

// EventSource streams Soroban contract events from RPC.
type EventSource struct {
	client rpc.Client
	query  EventQuery
}

// InvocationFrame is one contract in a transaction's nested invocation trace.
type InvocationFrame struct {
	ContractID string
	Function   string
}

// ApplyInvocationTrace annotates an event from an ordered root-to-leaf call
// trace. A trace must come from transaction metadata that preserves invocation
// nesting; the getEvents RPC response itself does not currently include it.
func ApplyInvocationTrace(event *Event, trace []InvocationFrame) {
	if event == nil || len(trace) == 0 {
		return
	}
	leaf := -1
	for i, frame := range trace {
		if frame.ContractID == event.ContractID {
			leaf = i
		}
	}
	if leaf < 0 {
		return
	}
	event.CallDepth = leaf
	event.InvocationPath = make([]string, leaf+1)
	for i := 0; i <= leaf; i++ {
		event.InvocationPath[i] = trace[i].ContractID
	}
	if leaf > 0 {
		event.ParentContractID = trace[leaf-1].ContractID
	}
}

// NewEventSource returns a Source over the given RPC client.
func NewEventSource(client rpc.Client, q EventQuery) (*EventSource, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if q.PageLimit == 0 {
		q.PageLimit = DefaultPageLimit
	}
	for _, t := range q.Topics {
		parsed, err := topicSegments(t)
		if err != nil {
			return nil, err
		}
		q.topics = append(q.topics, parsed)
	}
	return &EventSource{client: client, query: q}, nil
}

// Name implements Source.
func (s *EventSource) Name() string { return "events" }

// RetainsLedger reports whether the underlying client (when backed by an RPC
// failover pool) still has at least one healthy endpoint retaining ledger.
func (s *EventSource) RetainsLedger(ledger uint32) bool {
	if checker, ok := s.client.(retentionChecker); ok {
		return checker.RetainsLedger(ledger)
	}
	return false
}

// EndpointStatuses returns per-endpoint pool telemetry when the underlying
// client is a failover pool, or nil for a single-endpoint client.
func (s *EventSource) EndpointStatuses() []rpc.EndpointStatus {
	if p, ok := s.client.(interface{ Status() []rpc.EndpointStatus }); ok {
		return p.Status()
	}
	return nil
}

// Rewind implements Rewinder, repositioning a fresh fetch at ledger.
func (s *EventSource) Rewind(ledger uint32) { s.query.StartLedger = ledger }

// CursorLedger implements Source by parsing the RPC cursor format.
func (s *EventSource) CursorLedger(cursor string) (uint32, bool) {
	if cursor == "" {
		return 0, false
	}
	c, err := protocol.ParseCursor(cursor)
	if err != nil {
		return 0, false
	}
	return c.Ledger, true
}

// Fetch implements Source.
//
// The RPC rejects a request carrying both a ledger range and a cursor, so the
// first call uses StartLedger and every later one uses the cursor alone.
func (s *EventSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	ids := append([]string(nil), s.query.ContractIDs...)
	if s.query.Watchlist != nil {
		ids = s.query.Watchlist.ContractIDs()
		if len(ids) == 0 {
			return Batch{Records: []Record{}, NextCursor: cursor}, nil
		}
	}
	groups := splitContractIDs(ids)
	reqs := make([]protocol.GetEventsRequest, len(groups))
	for i, group := range groups {
		req, err := s.buildGroupRequest(cursor, group)
		if err != nil {
			return Batch{}, err
		}
		reqs[i] = req
	}

	var resps []protocol.GetEventsResponse
	if len(reqs) == 1 {
		resp, err := s.client.GetEvents(ctx, reqs[0])
		if err != nil {
			return Batch{}, err
		}
		resps = []protocol.GetEventsResponse{resp}
	} else {
		var err error
		resps, err = s.client.GetEventsBatch(ctx, reqs)
		if err != nil {
			return Batch{}, err
		}
	}

	initialCapacity := int(s.query.PageLimit)
	if s.query.PageLimit > DefaultPageLimit {
		initialCapacity = DefaultPageLimit
	}
	merged := Batch{Records: getRecordBuffer(initialCapacity)}
	seen := getEventIDSet()
	defer putEventIDSet(seen)

	var minFullCursor string
	var maxCursor string
	for _, resp := range resps {
		if resp.LatestLedger > merged.Latest {
			merged.Latest = resp.LatestLedger
			merged.LatestCloseTime = unixCloseTime(resp.LatestLedgerCloseTime)
		}
		if merged.Oldest == 0 || (resp.OldestLedger > 0 && resp.OldestLedger < merged.Oldest) {
			merged.Oldest = resp.OldestLedger
		}
		groupFull := uint(len(resp.Events)) >= s.query.PageLimit
		merged.Full = merged.Full || groupFull
		groupCursor := resp.Cursor
		if groupCursor == "" && len(resp.Events) > 0 {
			groupCursor = resp.Events[len(resp.Events)-1].ID
		}
		if groupFull && groupCursor != "" && (minFullCursor == "" || groupCursor < minFullCursor) {
			minFullCursor = groupCursor
		}
		if groupCursor != "" && (maxCursor == "" || groupCursor > maxCursor) {
			maxCursor = groupCursor
		}
		for _, e := range resp.Events {
			if _, ok := seen[e.ID]; ok {
				continue
			}
			seen[e.ID] = struct{}{}
			rec := eventRecord(e)
			if !s.query.IncludeFeeEvents && IsFeeEvent(rec.Event) {
				continue
			}
			merged.Records = append(merged.Records, rec)
		}
	}

	sort.Slice(merged.Records, func(i, j int) bool { return merged.Records[i].ID < merged.Records[j].ID })

	if len(groups) > 1 && merged.Full && minFullCursor != "" {
		// Truncate records beyond the earliest full group's cursor so the
		// tailer's high-water mark never jumps ahead of events that a fuller
		// group has not yet returned.
		cutoff := sort.Search(len(merged.Records), func(i int) bool {
			return merged.Records[i].ID > minFullCursor
		})
		merged.Records = merged.Records[:cutoff]
		merged.NextCursor = minFullCursor
	} else if maxCursor != "" {
		merged.NextCursor = maxCursor
	}
	if merged.NextCursor == "" {
		merged.NextCursor = cursor
	}
	return merged, nil
}

func (s *EventSource) releaseRecords(records []Record) {
	putRecordBuffer(records)
}

func splitContractIDs(ids []string) [][]string {
	if len(ids) == 0 {
		return [][]string{nil}
	}
	groups := make([][]string, 0, (len(ids)+MaxContractIDs-1)/MaxContractIDs)
	for len(ids) > 0 {
		n := len(ids)
		if n > MaxContractIDs {
			n = MaxContractIDs
		}
		groups = append(groups, append([]string(nil), ids[:n]...))
		ids = ids[n:]
	}
	return groups
}

func (s *EventSource) buildGroupRequest(cursor string, contractIDs []string) (protocol.GetEventsRequest, error) {
	req := protocol.GetEventsRequest{
		Filters: s.filters(contractIDs),
		Pagination: &protocol.PaginationOptions{
			Limit: s.query.PageLimit,
		},
	}

	if cursor == "" {
		req.StartLedger = s.query.StartLedger
	} else {
		parsed, err := protocol.ParseCursor(cursor)
		if err != nil {
			return protocol.GetEventsRequest{}, rpc.Permanent(fmt.Errorf("invalid cursor %q: %w", cursor, err))
		}
		req.Pagination.Cursor = &parsed
	}
	return req, nil
}

// AssetContractID resolves a Stellar asset specification ("native" or
// "CODE:ISSUER") offline to its Stellar Asset Contract (SAC) strkey address
// (C...) for the given network passphrase.
func AssetContractID(assetSpec, networkPassphrase string) (string, error) {
	spec := strings.TrimSpace(assetSpec)
	if spec == "" {
		return "", fmt.Errorf("asset specification is required (expected CODE:ISSUER or native)")
	}
	if networkPassphrase == "" {
		networkPassphrase = DefaultNetworkPassphrase
	}
	var asset xdr.Asset
	if strings.EqualFold(spec, "native") {
		asset = xdr.MustNewNativeAsset()
	} else {
		code, issuer, ok := strings.Cut(spec, ":")
		if !ok || code == "" || issuer == "" {
			return "", fmt.Errorf("invalid asset %q: expected CODE:ISSUER or native", assetSpec)
		}
		if _, err := strkey.Decode(strkey.VersionByteAccountID, issuer); err != nil {
			return "", fmt.Errorf("invalid asset issuer %q: %w", issuer, err)
		}
		var err error
		asset, err = xdr.NewCreditAsset(code, issuer)
		if err != nil {
			return "", fmt.Errorf("invalid asset %q: %w", assetSpec, err)
		}
	}
	raw, err := asset.ContractID(networkPassphrase)
	if err != nil {
		return "", fmt.Errorf("deriving SAC contract ID for %q: %w", assetSpec, err)
	}
	id, err := strkey.Encode(strkey.VersionByteContract, raw[:])
	if err != nil {
		return "", fmt.Errorf("encoding SAC contract ID for %q: %w", assetSpec, err)
	}
	return id, nil
}

// IsFeeEvent reports whether e is a CAP-67 transaction-level fee event.
func IsFeeEvent(e *Event) bool {
	if e == nil {
		return false
	}
	if e.SAC != nil && e.SAC.Action == SACFee {
		return true
	}
	if len(e.TopicXDR) == 0 {
		return false
	}
	var first xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(e.TopicXDR[0], &first); err != nil {
		return false
	}
	name, ok := scValName(first)
	return ok && name == string(SACFee)
}

// eventRecord converts an RPC event into a neutral Record.
func eventRecord(e protocol.EventInfo) Record {
	var closed time.Time
	if e.LedgerClosedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, e.LedgerClosedAt); err == nil {
			closed = parsed.UTC()
		}
	}
	return Record{
		ID:       e.ID,
		Sequence: uint32(e.Ledger), //nolint:gosec // ledger sequences are non-negative
		Time:     closed,
		Kind:     KindEvent,
		Event: &Event{
			Type:       e.EventType,
			ContractID: e.ContractID,
			TxHash:     e.TransactionHash,
			TxIndex:    e.TxIndex,
			OpIndex:    e.OpIndex,
			EventIndex: eventIndex(e.ID),
			TopicXDR:   e.TopicXDR,
			ValueXDR:   e.ValueXDR,
			SAC:        DecodeSAC(e.TopicXDR, e.ValueXDR),
		},
	}
}

func eventIndex(id string) uint32 {
	toid, event, ok := strings.Cut(id, "-")
	if !ok || strings.Contains(event, "-") {
		return 0
	}
	if _, err := strconv.ParseInt(toid, 10, 64); err != nil {
		return 0
	}
	index, err := strconv.ParseUint(event, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(index)
}

// SACDecimals is the fixed number of fractional digits in a Stellar Asset
// Contract amount: one stroop is 1/10^7 of a token.
const SACDecimals = 7

// SACAction identifies one of the built-in Stellar Asset Contract token events.
type SACAction string

// SACTransfer moves an amount from one address to another.
const SACTransfer SACAction = "transfer"

// SACMint increases the supply by crediting an address.
const SACMint SACAction = "mint"

// SACClawback removes an amount from an address at the issuer's request.
const SACClawback SACAction = "clawback"

// SACBurn destroys an amount held by an address.
const SACBurn SACAction = "burn"

// SACSetAuthorized changes whether an address may use its balance.
const SACSetAuthorized SACAction = "set_authorized"

// SACFee is a CAP-67 transaction-level fee charge or refund emitted on the
// native XLM Stellar Asset Contract.
const SACFee SACAction = "fee"

// SACEvent is a decoded built-in Stellar Asset Contract token event. Amount is
// the raw integer in stroops; use AmountString to render it as a token amount.
// Asset is the SEP-11 label from the trailing topic ("native" becomes "XLM")
// and is empty when the event uses the older shape without an asset topic.
type SACEvent struct {
	// Action is the token operation the event reports.
	Action SACAction
	// Asset is the normalized SEP-11 asset label, if the event carried one.
	Asset string
	// From is the source address for transfer, burn and clawback events.
	From string
	// To is the destination address for transfer and mint events, and the
	// affected address for set_authorized events.
	To string
	// Account is the single address acted on by mint, burn, clawback and
	// set_authorized events; it duplicates To or From for those actions.
	Account string
	// Admin is the administrator address in legacy admin-topic events.
	Admin string
	// Amount is the raw stroop amount; it is nil for set_authorized events.
	Amount *big.Int
	// Authorized is the new authorization flag for set_authorized events.
	Authorized *bool
	// MuxedID is the numeric to_muxed_id carried in CAP-67 map-shaped payloads
	// (muxed account ID or classic MEMO_ID).
	MuxedID *uint64
	// MuxedMemo is the non-numeric to_muxed_id carried in CAP-67 map-shaped
	// payloads (text for MEMO_TEXT, hex-encoded bytes for MEMO_HASH/MEMO_RETURN).
	MuxedMemo string
}

// DecodeSAC decodes base64 ScVal topics and value into a SACEvent. It returns
// nil when the XDR is malformed or the event does not match a built-in SAC
// token shape, so callers can keep their normal rendering for those events.
func DecodeSAC(topics []string, valueXDR string) *SACEvent {
	if len(topics) == 0 || len(topics) > 4 {
		return nil
	}
	vals := make([]xdr.ScVal, 0, len(topics))
	for _, topic := range topics {
		var val xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(topic, &val); err != nil {
			return nil
		}
		vals = append(vals, val)
	}
	if vals[0].Type != xdr.ScValTypeScvSymbol {
		return nil
	}
	name, ok := scValName(vals[0])
	if !ok {
		return nil
	}
	action := SACAction(name)
	switch action {
	case SACTransfer, SACMint, SACClawback, SACBurn, SACSetAuthorized, SACFee:
	default:
		return nil
	}

	var value xdr.ScVal
	if err := xdr.SafeUnmarshalBase64(valueXDR, &value); err != nil {
		return nil
	}

	asset := ""
	addressVals := vals[1:]
	if len(addressVals) > 0 {
		if label, ok := sacAssetLabel(addressVals[len(addressVals)-1]); ok {
			asset = label
			addressVals = addressVals[:len(addressVals)-1]
		} else if _, isString := addressVals[len(addressVals)-1].GetStr(); isString {
			return nil
		}
	}

	addresses := make([]string, 0, len(addressVals))
	var topicAuthorized *bool
	for _, val := range addressVals {
		if action == SACSetAuthorized {
			if authorized, ok := val.GetB(); ok {
				if topicAuthorized != nil {
					return nil
				}
				topicAuthorized = &authorized
				continue
			}
		}
		address, ok := scValAddress(val)
		if !ok {
			return nil
		}
		addresses = append(addresses, address)
	}

	sac := &SACEvent{Action: action, Asset: asset}
	switch action {
	case SACTransfer:
		if len(addresses) != 2 {
			return nil
		}
		sac.From, sac.To = addresses[0], addresses[1]
	case SACMint:
		if len(addresses) < 1 || len(addresses) > 2 {
			return nil
		}
		if len(addresses) == 2 {
			sac.Admin = addresses[0]
		}
		sac.To = addresses[len(addresses)-1]
		sac.Account = sac.To
	case SACClawback:
		if len(addresses) < 1 || len(addresses) > 2 {
			return nil
		}
		if len(addresses) == 2 {
			sac.Admin = addresses[0]
		}
		sac.From = addresses[len(addresses)-1]
		sac.Account = sac.From
	case SACBurn:
		if len(addresses) != 1 {
			return nil
		}
		sac.From = addresses[0]
		sac.Account = sac.From
	case SACFee:
		if len(addresses) != 1 {
			return nil
		}
		sac.From = addresses[0]
		sac.Account = sac.From
		if sac.Asset == "" {
			sac.Asset = "XLM"
		}
	case SACSetAuthorized:
		if len(addresses) < 1 || len(addresses) > 2 {
			return nil
		}
		if len(addresses) == 2 {
			sac.Admin = addresses[0]
		}
		sac.To = addresses[len(addresses)-1]
		sac.Account = sac.To
		if topicAuthorized != nil {
			if value.Type != xdr.ScValTypeScvVoid {
				return nil
			}
			sac.Authorized = topicAuthorized
		} else {
			authorized, ok := value.GetB()
			if !ok {
				return nil
			}
			sac.Authorized = &authorized
		}
		return sac
	}

	amount, muxedID, muxedMemo, ok := sacAmount(value)
	if !ok {
		return nil
	}
	sac.Amount = amount
	sac.MuxedID = muxedID
	sac.MuxedMemo = muxedMemo
	return sac
}

func sacAssetLabel(value xdr.ScVal) (string, bool) {
	label, ok := value.GetStr()
	if !ok {
		return "", false
	}
	s := string(label)
	if s == "native" {
		return "XLM", true
	}
	separator := strings.LastIndex(s, ":")
	if separator <= 0 || separator == len(s)-1 || s[separator+1] != 'G' {
		return "", false
	}
	return s[:separator], true
}

func sacAmount(value xdr.ScVal) (*big.Int, *uint64, string, bool) {
	if entries, ok := value.GetMap(); ok {
		if entries == nil {
			return nil, nil, "", false
		}
		var amount *big.Int
		var muxedID *uint64
		var muxedMemo string
		for _, entry := range *entries {
			key, ok := scValName(entry.Key)
			if !ok {
				continue
			}
			switch key {
			case "amount":
				parsed, ok := scValInteger(entry.Val)
				if !ok {
					return nil, nil, "", false
				}
				amount = parsed
			case "to_muxed_id":
				switch entry.Val.Type {
				case xdr.ScValTypeScvU64:
					id, ok := entry.Val.GetU64()
					if !ok {
						return nil, nil, "", false
					}
					v := uint64(id)
					muxedID = &v
				case xdr.ScValTypeScvString:
					str, ok := entry.Val.GetStr()
					if !ok {
						return nil, nil, "", false
					}
					muxedMemo = string(str)
				case xdr.ScValTypeScvBytes:
					raw, ok := entry.Val.GetBytes()
					if !ok {
						return nil, nil, "", false
					}
					muxedMemo = hex.EncodeToString(raw)
				default:
					return nil, nil, "", false
				}
			}
		}
		return amount, muxedID, muxedMemo, amount != nil
	}
	amount, ok := scValInteger(value)
	if !ok {
		return nil, nil, "", false
	}
	return amount, nil, "", true
}

// FormatSACAmount renders a raw stroop amount as fixed-point decimal text with
// the requested number of fraction digits, using integer arithmetic only.
func FormatSACAmount(amount *big.Int, decimals int) string {
	if amount == nil || decimals < 0 {
		return ""
	}
	ten := big.NewInt(10)
	absolute := new(big.Int).Abs(amount)
	scaled := new(big.Int).Set(absolute)
	if decimals < SACDecimals {
		scaled.Quo(scaled, new(big.Int).Exp(ten, big.NewInt(int64(SACDecimals-decimals)), nil))
	} else if decimals > SACDecimals {
		scaled.Mul(scaled, new(big.Int).Exp(ten, big.NewInt(int64(decimals-SACDecimals)), nil))
	}
	whole, fraction := new(big.Int).QuoRem(scaled, new(big.Int).Exp(ten, big.NewInt(int64(decimals)), nil), new(big.Int))
	result := whole.String()
	if decimals > 0 {
		digits := fraction.String()
		result += "." + strings.Repeat("0", decimals-len(digits)) + digits
	}
	if amount.Sign() < 0 && absolute.Sign() != 0 {
		result = "-" + result
	}
	return result
}

// AmountString renders the full seven-decimal token amount.
func (s *SACEvent) AmountString() string {
	if s == nil {
		return ""
	}
	return FormatSACAmount(s.Amount, SACDecimals)
}

// Summary renders a short token summary such as
// "transfer: G... -> G... (100.00 USDC)". Amounts are shown with two decimal
// places; AmountString keeps the full seven-decimal precision.
func (s *SACEvent) Summary() string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString(string(s.Action))
	b.WriteString(": ")
	switch s.Action {
	case SACTransfer:
		b.WriteString(s.From)
		if s.To != "" {
			b.WriteString(" -> " + s.To)
		}
	case SACSetAuthorized:
		b.WriteString(s.Account)
	case SACMint:
		b.WriteString(s.Account)
	case SACBurn, SACClawback, SACFee:
		b.WriteString(s.Account)
	}
	if s.Amount != nil {
		b.WriteString(" (")
		b.WriteString(FormatSACAmount(s.Amount, 2))
		if s.Asset != "" {
			b.WriteString(" " + s.Asset)
		}
		b.WriteString(")")
	} else if s.Authorized != nil {
		state := "deauthorized"
		if *s.Authorized {
			state = "authorized"
		}
		b.WriteString(" (" + state + ")")
	}
	return b.String()
}

// filters builds the single server-side filter prism uses.
//
// The RPC supports several filter objects, but combining contract IDs and
// topics into one filter matches what `stellar events` does and keeps the
// matching semantics identical between the two tools.
func (s *EventSource) filters(contractIDs []string) []protocol.EventFilter {
	f := protocol.EventFilter{}
	if len(contractIDs) > 0 {
		f.ContractIDs = contractIDs
	}
	if len(s.query.EventTypes) > 0 {
		set := protocol.EventTypeSet{}
		for _, t := range s.query.EventTypes {
			set[t] = nil
		}
		f.EventType = set
	}
	f.Topics = append(f.Topics, s.query.topics...)
	if len(f.ContractIDs) == 0 && len(f.Topics) == 0 && len(f.EventType) == 0 {
		return []protocol.EventFilter{}
	}
	return []protocol.EventFilter{f}
}

// topicSegments parses one comma-separated topic filter into the server's
// segment representation.
//
// Non-wildcard segments are base64 ScVals, decoded through lens so that an
// invalid segment produces the same error wording a user would see from
// `lens decode`, and so a typo is caught locally rather than as a generic
// server rejection.
func topicSegments(filter string) (protocol.TopicFilter, error) {
	parts := strings.Split(filter, ",")
	segs := make(protocol.TopicFilter, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("topic filter %q has an empty segment", filter)
		}

		if part == protocol.WildCardExactOne || part == protocol.WildCardZeroOrMore {
			wildcard := part
			segs = append(segs, protocol.SegmentFilter{Wildcard: &wildcard})
			continue
		}

		value, err := lens.DecodeAs(part, "ScVal")
		if err != nil {
			return nil, fmt.Errorf("topic segment %q is not a base64 ScVal: %w", part, err)
		}
		scv, ok := value.Raw.(*xdr.ScVal)
		if !ok {
			return nil, fmt.Errorf("topic segment %q did not decode to an ScVal", part)
		}
		segs = append(segs, protocol.SegmentFilter{ScVal: scv})
	}
	return segs, nil
}

// -----------------------------------------------------------------------------
// Zero-Copy & Object Pooling Optimizations for Event Extraction (Issue #346)
// -----------------------------------------------------------------------------

var (
	recordPool = sync.Pool{
		New: func() any {
			return &Record{
				Kind: KindEvent,
				Event: &Event{
					TopicXDR: make([]string, 0, 4),
				},
			}
		},
	}

	eventPool = sync.Pool{
		New: func() any {
			return &Event{
				TopicXDR: make([]string, 0, 4),
			}
		},
	}

	topicSlicePool = sync.Pool{
		New: func() any {
			s := make([]string, 0, 8)
			return &s
		},
	}
)

// GetRecord borrows a Record from the pool.
func GetRecord() *Record {
	r, ok := recordPool.Get().(*Record)
	if !ok {
		r = &Record{
			Kind:  KindEvent,
			Event: GetEvent(),
		}
		return r
	}
	if r.Event == nil {
		r.Event = GetEvent()
	}
	r.Kind = KindEvent
	return r
}

// PutRecord returns a Record and its nested Event to the pool.
func PutRecord(r *Record) {
	if r == nil {
		return
	}
	if r.Event != nil {
		PutEvent(r.Event)
		r.Event = nil
	}
	*r = Record{}
	recordPool.Put(r)
}

// GetEvent borrows an Event from the pool.
func GetEvent() *Event {
	e, ok := eventPool.Get().(*Event)
	if !ok {
		return &Event{
			TopicXDR: make([]string, 0, 4),
		}
	}
	e.TopicXDR = e.TopicXDR[:0]
	e.InvocationPath = nil
	return e
}

// PutEvent returns an Event to the pool.
func PutEvent(e *Event) {
	if e == nil {
		return
	}
	if cap(e.TopicXDR) > 64 {
		e.TopicXDR = make([]string, 0, 4)
	} else {
		e.TopicXDR = e.TopicXDR[:0]
	}
	e.Type = ""
	e.Stage = ""
	e.Source = ""
	e.ContractID = ""
	e.TxHash = ""
	e.TxIndex = 0
	e.OpIndex = 0
	e.EventIndex = 0
	e.ValueXDR = ""
	e.SAC = nil
	e.CallDepth = 0
	e.ParentContractID = ""
	e.InvocationPath = nil
	eventPool.Put(e)
}

// GetTopicSlice borrows a string slice for topics from the pool.
func GetTopicSlice(capacity int) []string {
	ptr, ok := topicSlicePool.Get().(*[]string)
	if !ok {
		return make([]string, 0, capacity)
	}
	s := *ptr
	if cap(s) < capacity {
		s = make([]string, 0, capacity)
	} else {
		s = s[:0]
	}
	return s
}

// PutTopicSlice returns a string slice to the pool.
func PutTopicSlice(s []string) {
	if cap(s) > 64 {
		return
	}
	s = s[:0]
	topicSlicePool.Put(&s)
}

// EventPageArena provides a zero-copy memory arena for extracting events
// across a ledger or page with bounded lifetime.
type EventPageArena struct {
	buf []byte
	enc *xdr.EncodingBuffer
}

// NewEventPageArena creates a new EventPageArena instance.
func NewEventPageArena() *EventPageArena {
	return &EventPageArena{
		buf: make([]byte, 0, 64*1024),
		enc: xdr.NewEncodingBuffer(),
	}
}

var eventPageArenaPool = sync.Pool{
	New: func() any {
		return NewEventPageArena()
	},
}

// Reset clears the arena buffer for reuse.
func (a *EventPageArena) Reset() {
	a.buf = a.buf[:0]
}

// EncodeScValBase64 encodes an ScVal into base64 and returns an independent
// copy whose lifetime is not tied to the arena. The caller must not keep
// the returned string beyond the function that used the arena.
func (a *EventPageArena) EncodeScValBase64(val xdr.EncoderTo) (string, error) {
	if val == nil {
		return "", nil
	}
	raw, err := a.enc.UnsafeMarshalBinary(val)
	if err != nil {
		return "", err
	}
	encLen := base64.StdEncoding.EncodedLen(len(raw))
	start := len(a.buf)
	if cap(a.buf)-start < encLen {
		newCap := cap(a.buf) * 2
		if newCap < start+encLen {
			newCap = start + encLen + 1024
		}
		newBuf := make([]byte, start, newCap)
		copy(newBuf, a.buf)
		a.buf = newBuf
	}
	a.buf = a.buf[:start+encLen]
	base64.StdEncoding.Encode(a.buf[start:], raw)
	// Return a copy of the string data that is not tied to the arena buffer.
	s := string(a.buf[start : start+encLen])
	return s, nil
}

// FormatID formats a record ID directly into the arena buffer and returns an
// independent copy. The caller must not keep the returned string beyond the
// function that used the arena.
func (a *EventPageArena) FormatID(seq uint32, txIdx, evtIdx int) string {
	start := len(a.buf)
	needed := 24 // "0001234567-000000-000000"
	if cap(a.buf)-start < needed {
		a.buf = append(a.buf, make([]byte, needed)...)
		a.buf = a.buf[:start]
	}
	formatted := fmt.Sprintf("%010d-%06d-%06d", seq, txIdx, evtIdx)
	a.buf = append(a.buf, formatted...)
	// Return a copy of the string data that is not tied to the arena buffer.
	s := string(a.buf[start : start+len(formatted)])
	return s
}

// FormatTxHash formats a transaction hash hex directly into the arena buffer and
// returns an independent copy. The caller must not keep the returned string
// beyond the function that used the arena.
func (a *EventPageArena) FormatTxHash(h xdr.Hash) string {
	start := len(a.buf)
	needed := hex.EncodedLen(len(h))
	if cap(a.buf)-start < needed {
		a.buf = append(a.buf, make([]byte, needed)...)
		a.buf = a.buf[:start]
	}
	curLen := len(a.buf)
	a.buf = a.buf[:curLen+needed]
	hex.Encode(a.buf[curLen:], h[:])
	// Return a copy of the string data that is not tied to the arena buffer.
	s := string(a.buf[start : start+needed])
	return s
}

// EncodeScValBase64ZeroCopy serializes an ScVal to base64 with proper allocation.
// It returns an independently-owned string so the caller is not tied to the arena lifetime.
// This function always allocates new memory and should be used when the caller
// needs strings that outlive the arena scope.
func EncodeScValBase64ZeroCopy(val *xdr.ScVal) (string, error) {
	if val == nil {
		return "", nil
	}
	s, err := xdr.MarshalBase64(val)
	if err != nil {
		return "", err
	}
	return s, nil
}

type extractedMetaEvent struct {
	event   xdr.ContractEvent
	opIndex uint32
	stage   string
	source  string
}

func transactionEventStageName(stage xdr.TransactionEventStage) string {
	switch stage {
	case xdr.TransactionEventStageTransactionEventStageBeforeAllTxs:
		return EventStageBeforeAllTxs
	case xdr.TransactionEventStageTransactionEventStageAfterTx:
		return EventStageAfterTx
	case xdr.TransactionEventStageTransactionEventStageAfterAllTxs:
		return EventStageAfterAllTxs
	default:
		return ""
	}
}

func collectMetaEvents(meta xdr.TransactionMeta) []extractedMetaEvent {
	var out []extractedMetaEvent
	if meta.V == 3 && meta.V3 != nil && meta.V3.SorobanMeta != nil {
		out = make([]extractedMetaEvent, 0, len(meta.V3.SorobanMeta.Events))
		for _, ce := range meta.V3.SorobanMeta.Events {
			out = append(out, extractedMetaEvent{
				event:  ce,
				source: EventSourceContract,
			})
		}
		return out
	}
	if meta.V == 4 && meta.V4 != nil {
		txSource := EventSourceClassic
		if meta.V4.SorobanMeta != nil {
			txSource = EventSourceContract
		}
		for opIdx, op := range meta.V4.Operations {
			for _, ce := range op.Events {
				out = append(out, extractedMetaEvent{
					event:   ce,
					opIndex: uint32(opIdx),
					source:  txSource,
				})
			}
		}
		for _, te := range meta.V4.Events {
			out = append(out, extractedMetaEvent{
				event:  te.Event,
				stage:  transactionEventStageName(te.Stage),
				source: txSource,
			})
		}
	}
	return out
}

// ExtractEventsFromLedgerCloseMeta extracts Soroban and CAP-67 unified asset
// events from LedgerCloseMeta using zero-copy byte slicing and sync.Pool optimizations.
func ExtractEventsFromLedgerCloseMeta(lcm *xdr.LedgerCloseMeta) []Record {
	if lcm == nil {
		return nil
	}

	seq := lcm.LedgerSequence()
	closeTime := lcm.ClosedAt()
	txCount := lcm.CountTransactions()

	arena, ok := eventPageArenaPool.Get().(*EventPageArena)
	if !ok {
		arena = NewEventPageArena()
	}
	arena.Reset()
	defer eventPageArenaPool.Put(arena)

	records := make([]Record, 0, txCount*4)

	for txIdx := 0; txIdx < txCount; txIdx++ {
		txHash := arena.FormatTxHash(lcm.TransactionHash(txIdx))
		meta := lcm.TxApplyProcessing(txIdx)
		events := collectMetaEvents(meta)

		for evtIdx, item := range events {
			evt := item.event
			var contractID string
			if evt.ContractId != nil {
				if id, err := strkey.Encode(strkey.VersionByteContract, evt.ContractId[:]); err == nil {
					contractID = id
				}
			}

			var eventType string
			switch evt.Type {
			case xdr.ContractEventTypeContract:
				eventType = protocol.EventTypeContract
			case xdr.ContractEventTypeSystem:
				eventType = protocol.EventTypeSystem
			case xdr.ContractEventTypeDiagnostic:
				eventType = protocol.EventTypeDiagnostic
			default:
				eventType = "unknown"
			}

			topicCount := 0
			if evt.Body.V0 != nil {
				topicCount = len(evt.Body.V0.Topics)
			}

			topics := GetTopicSlice(topicCount)
			if evt.Body.V0 != nil {
				for i := range evt.Body.V0.Topics {
					topicStr, err := arena.EncodeScValBase64(&evt.Body.V0.Topics[i])
					if err == nil {
						topics = append(topics, topicStr)
					}
				}
			}

			var valueStr string
			if evt.Body.V0 != nil {
				if valStr, err := arena.EncodeScValBase64(&evt.Body.V0.Data); err == nil {
					valueStr = valStr
				}
			}

			id := arena.FormatID(seq, txIdx, evtIdx)
			r := Record{
				ID:       id,
				Sequence: seq,
				Time:     closeTime,
				Kind:     KindEvent,
				Event: &Event{
					Type:       eventType,
					Stage:      item.stage,
					Source:     item.source,
					ContractID: contractID,
					TxHash:     txHash,
					TxIndex:    uint32(txIdx),
					OpIndex:    item.opIndex,
					EventIndex: uint32(evtIdx),
					TopicXDR:   topics,
					ValueXDR:   valueStr,
					SAC:        DecodeSAC(topics, valueStr),
				},
			}
			records = append(records, r)
		}
	}

	return records
}

// ExtractEventsFromLedgerCloseMetaPooled extracts events returning pooled *Record instances.
// Callers can process records within page lifetime and call ReleaseEvents when finished.
func ExtractEventsFromLedgerCloseMetaPooled(lcm *xdr.LedgerCloseMeta) []*Record {
	if lcm == nil {
		return nil
	}

	seq := lcm.LedgerSequence()
	closeTime := lcm.ClosedAt()
	txCount := lcm.CountTransactions()

	arena, ok := eventPageArenaPool.Get().(*EventPageArena)
	if !ok {
		arena = NewEventPageArena()
	}
	arena.Reset()

	records := make([]*Record, 0, txCount*4)

	for txIdx := 0; txIdx < txCount; txIdx++ {
		txHash := arena.FormatTxHash(lcm.TransactionHash(txIdx))
		meta := lcm.TxApplyProcessing(txIdx)
		events := collectMetaEvents(meta)

		for evtIdx, item := range events {
			evt := item.event
			var contractID string
			if evt.ContractId != nil {
				if id, err := strkey.Encode(strkey.VersionByteContract, evt.ContractId[:]); err == nil {
					contractID = id
				}
			}

			var eventType string
			switch evt.Type {
			case xdr.ContractEventTypeContract:
				eventType = protocol.EventTypeContract
			case xdr.ContractEventTypeSystem:
				eventType = protocol.EventTypeSystem
			case xdr.ContractEventTypeDiagnostic:
				eventType = protocol.EventTypeDiagnostic
			default:
				eventType = "unknown"
			}

			topicCount := 0
			if evt.Body.V0 != nil {
				topicCount = len(evt.Body.V0.Topics)
			}

			topics := GetTopicSlice(topicCount)
			if evt.Body.V0 != nil {
				for i := range evt.Body.V0.Topics {
					topicStr, err := arena.EncodeScValBase64(&evt.Body.V0.Topics[i])
					if err == nil {
						topics = append(topics, topicStr)
					}
				}
			}

			var valueStr string
			if evt.Body.V0 != nil {
				if valStr, err := arena.EncodeScValBase64(&evt.Body.V0.Data); err == nil {
					valueStr = valStr
				}
			}

			r := GetRecord()
			r.ID = arena.FormatID(seq, txIdx, evtIdx)
			r.Sequence = seq
			r.Time = closeTime
			r.Kind = KindEvent
			r.Event.Type = eventType
			r.Event.Stage = item.stage
			r.Event.Source = item.source
			r.Event.ContractID = contractID
			r.Event.TxHash = txHash
			r.Event.TxIndex = uint32(txIdx)
			r.Event.OpIndex = item.opIndex
			r.Event.EventIndex = uint32(evtIdx)
			r.Event.TopicXDR = topics
			r.Event.ValueXDR = valueStr
			r.Event.SAC = DecodeSAC(topics, valueStr)

			records = append(records, r)
		}
	}

	eventPageArenaPool.Put(arena)
	return records
}

// ReleaseEvents returns a batch of pooled *Record instances back to the pool.
func ReleaseEvents(records []*Record) {
	for _, r := range records {
		if r != nil {
			if r.Event != nil && len(r.Event.TopicXDR) > 0 {
				PutTopicSlice(r.Event.TopicXDR)
				r.Event.TopicXDR = nil
			}
			PutRecord(r)
		}
	}
}

// ExtractEventsFromLedgerCloseMetaStandard extracts events using standard unoptimized allocations,
// used as a baseline to benchmark the zero-copy and pooling improvements.
func ExtractEventsFromLedgerCloseMetaStandard(lcm *xdr.LedgerCloseMeta) []Record {
	if lcm == nil {
		return nil
	}

	seq := lcm.LedgerSequence()
	closeTime := lcm.ClosedAt()
	txCount := lcm.CountTransactions()

	var records []Record

	for txIdx := 0; txIdx < txCount; txIdx++ {
		txHashBytes := lcm.TransactionHash(txIdx)
		txHash := hex.EncodeToString(txHashBytes[:])
		meta := lcm.TxApplyProcessing(txIdx)
		events := collectMetaEvents(meta)

		for evtIdx, item := range events {
			evt := item.event
			var contractID string
			if evt.ContractId != nil {
				if id, err := strkey.Encode(strkey.VersionByteContract, evt.ContractId[:]); err == nil {
					contractID = id
				}
			}

			var eventType string
			switch evt.Type {
			case xdr.ContractEventTypeContract:
				eventType = protocol.EventTypeContract
			case xdr.ContractEventTypeSystem:
				eventType = protocol.EventTypeSystem
			case xdr.ContractEventTypeDiagnostic:
				eventType = protocol.EventTypeDiagnostic
			default:
				eventType = "unknown"
			}

			var topics []string
			if evt.Body.V0 != nil {
				topics = make([]string, 0, len(evt.Body.V0.Topics))
				for _, t := range evt.Body.V0.Topics {
					if s, err := xdr.MarshalBase64(t); err == nil {
						topics = append(topics, s)
					}
				}
			}

			var valueStr string
			if evt.Body.V0 != nil {
				if valStr, err := xdr.MarshalBase64(evt.Body.V0.Data); err == nil {
					valueStr = valStr
				}
			}

			r := Record{
				ID:       fmt.Sprintf("%010d-%06d-%06d", seq, txIdx, evtIdx),
				Sequence: seq,
				Time:     closeTime,
				Kind:     KindEvent,
				Event: &Event{
					Type:       eventType,
					Stage:      item.stage,
					Source:     item.source,
					ContractID: contractID,
					TxHash:     txHash,
					TxIndex:    uint32(txIdx),
					OpIndex:    item.opIndex,
					EventIndex: uint32(evtIdx),
					TopicXDR:   topics,
					ValueXDR:   valueStr,
					SAC:        DecodeSAC(topics, valueStr),
				},
			}
			records = append(records, r)
		}
	}

	return records
}
