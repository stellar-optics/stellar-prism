package stream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// DefaultStorageChangePageLimit is the page size requested for storage
// change streams. It matches the transaction page size because changes are
// extracted from transaction metadata.
const DefaultStorageChangePageLimit = DefaultTransactionPageLimit

// DefaultTTLWarningLedgers is the default remaining-ledger threshold below
// which a TTL record is flagged as a warning.
const DefaultTTLWarningLedgers uint32 = 1000

// DefaultLedgerCloseTime is the average close time assumed when a TTL warning
// threshold is given as a duration (for example "7d"). Stellar ledgers target
// about five seconds.
const DefaultLedgerCloseTime = 5 * time.Second

// Storage change types exposed to filters and sinks.
const (
	StorageChangeCreated  = "created"
	StorageChangeUpdated  = "updated"
	StorageChangeRemoved  = "removed"
	StorageChangeRestored = "restored"

	StorageEntryContractData = "contract_data"
	StorageEntryContractCode = "contract_code"
	StorageEntryTTL          = "ttl"
)

// StorageChangeQuery describes which storage mutations to stream.
type StorageChangeQuery struct {
	// StartLedger is where a fresh stream begins. Zero means start from the
	// server's newest ledger.
	StartLedger uint32
	// PageLimit is the page size to request.
	PageLimit uint
	// ContractIDs limits results to these strkey contract addresses. Contract
	// code and TTL entries are not tied to a contract address and are
	// therefore omitted when this filter is set.
	ContractIDs []string
	// ChangeTypes limits results to created, updated, removed or restored.
	// Empty means all.
	ChangeTypes []string
	// EntryTypes limits results to contract_data, contract_code or ttl.
	// Empty means all three.
	EntryTypes []string
	// Keys limits results to contract data entries whose storage key is one
	// of these base64 XDR ScVals, for example a Balance(address) map key or
	// the contract instance key (AAAAFA==). Contract code and TTL entries
	// have no ScVal key and are therefore omitted when this filter is set.
	// See docs/guides/storage_change_streaming.md.
	Keys []string
	// SkipUnknownMeta skips transactions whose result metadata uses a meta
	// version newer than the SDK can decode instead of failing the stream.
	SkipUnknownMeta bool
	// TTLWarningLedgers is the remaining-ledger threshold for TTL entries.
	// Zero uses DefaultTTLWarningLedgers unless TTLWarningLedgersSet is true.
	TTLWarningLedgers uint32
	// TTLWarningLedgersSet lets a caller configure an explicit zero threshold,
	// which disables TTL warnings.
	TTLWarningLedgersSet bool
	// TTLWarningPersistentLedgers overrides TTLWarningLedgers for persistent
	// entries. Zero falls back to TTLWarningLedgers unless the Set flag is true.
	TTLWarningPersistentLedgers    uint32
	TTLWarningPersistentLedgersSet bool
	// TTLWarningTemporaryLedgers overrides TTLWarningLedgers for temporary
	// entries. Zero falls back to TTLWarningLedgers unless the Set flag is true.
	TTLWarningTemporaryLedgers    uint32
	TTLWarningTemporaryLedgersSet bool
}

// ttlWarningThresholds holds the resolved thresholds used by a source.
type ttlWarningThresholds struct {
	defaultThreshold    uint32
	persistentThreshold uint32
	temporaryThreshold  uint32
}

// ParseTTLWarningLedgers parses a TTL warning threshold given either as a
// non-negative ledger count ("1500") or as a duration ("7d", "36h"). A
// duration is converted to ledgers using averageCloseTime; when that is zero
// or negative, DefaultLedgerCloseTime is used. A zero count disables warnings.
func ParseTTLWarningLedgers(value string, averageCloseTime time.Duration) (uint32, error) {
	v := strings.TrimSpace(strings.ToLower(value))
	if v == "" {
		return 0, fmt.Errorf("empty TTL warning threshold")
	}
	if averageCloseTime <= 0 {
		averageCloseTime = DefaultLedgerCloseTime
	}
	if days, ok := strings.CutSuffix(v, "d"); ok {
		n, err := strconv.ParseUint(strings.TrimSpace(days), 10, 32)
		if err != nil {
			return 0, fmt.Errorf("%q: expected a whole number of days, such as 7d", value)
		}
		return ledgersForDuration(time.Duration(n)*24*time.Hour, averageCloseTime), nil
	}
	if n, err := strconv.ParseUint(v, 10, 32); err == nil {
		return uint32(n), nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%q: expected a ledger count or duration such as 7d or 36h", value)
	}
	if d < 0 {
		return 0, fmt.Errorf("%q must not be negative", value)
	}
	return ledgersForDuration(d, averageCloseTime), nil
}

func ledgersForDuration(d, averageCloseTime time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	ledgers := math.Ceil(float64(d) / float64(averageCloseTime))
	if ledgers < 1 {
		return 1
	}
	if ledgers > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(ledgers)
}

func resolveTTLWarningThresholds(q StorageChangeQuery) ttlWarningThresholds {
	defaultThreshold := DefaultTTLWarningLedgers
	if q.TTLWarningLedgersSet || q.TTLWarningLedgers != 0 {
		defaultThreshold = q.TTLWarningLedgers
	}
	persistent := defaultThreshold
	if q.TTLWarningPersistentLedgersSet || q.TTLWarningPersistentLedgers != 0 {
		persistent = q.TTLWarningPersistentLedgers
	}
	temporary := defaultThreshold
	if q.TTLWarningTemporaryLedgersSet || q.TTLWarningTemporaryLedgers != 0 {
		temporary = q.TTLWarningTemporaryLedgers
	}
	return ttlWarningThresholds{
		defaultThreshold:    defaultThreshold,
		persistentThreshold: persistent,
		temporaryThreshold:  temporary,
	}
}

func (t ttlWarningThresholds) forDurability(durability string) uint32 {
	switch durability {
	case "persistent":
		return t.persistentThreshold
	case "temporary":
		return t.temporaryThreshold
	default:
		return t.defaultThreshold
	}
}

// StorageChangeSource streams contract-related ledger entry mutations by
// decoding the metadata attached to each transaction.
//
// It wraps TransactionSource rather than calling RPC itself, so transaction
// pagination and cursor semantics are shared and the tailer's delivery
// guarantee applies unchanged.
type StorageChangeSource struct {
	tx      *TransactionSource
	query   StorageChangeQuery
	changes map[string]bool
	entries map[string]bool
	// keys holds the canonical base64 XDR of every --key filter value.
	keys       map[string]bool
	entryState map[string]string
	// keyDurability maps a hex key hash to the durability of its target
	// entry, so TTL records can apply the persistent or temporary threshold.
	keyDurability map[string]string
	thresholds    ttlWarningThresholds
}

// NewStorageChangeSource returns a Source over the given RPC client.
//
// Filters are validated up front: a typo in --change or --entry is reported
// immediately rather than producing a stream that silently matches nothing.
func NewStorageChangeSource(client rpc.Client, q StorageChangeQuery) (*StorageChangeSource, error) {
	if client == nil {
		return nil, fmt.Errorf("storage change source: rpc client is required")
	}
	if q.PageLimit == 0 {
		q.PageLimit = DefaultStorageChangePageLimit
	}

	changes, err := normalizeSet(q.ChangeTypes,
		StorageChangeCreated, StorageChangeUpdated, StorageChangeRemoved, StorageChangeRestored)
	if err != nil {
		return nil, fmt.Errorf("storage change source: %w", err)
	}
	entries, err := normalizeSet(q.EntryTypes,
		StorageEntryContractData, StorageEntryContractCode, StorageEntryTTL)
	if err != nil {
		return nil, fmt.Errorf("storage change source: %w", err)
	}

	keys, err := normalizeScValKeys(q.Keys)
	if err != nil {
		return nil, fmt.Errorf("storage change source: %w", err)
	}

	return &StorageChangeSource{
		tx: NewTransactionSource(client, TransactionQuery{
			StartLedger: q.StartLedger,
			PageLimit:   q.PageLimit,
		}),
		query:         q,
		changes:       changes,
		entries:       entries,
		keys:          keys,
		entryState:    make(map[string]string),
		keyDurability: make(map[string]string),
		thresholds:    resolveTTLWarningThresholds(q),
	}, nil
}

// normalizeScValKeys decodes every key filter as a base64 XDR ScVal and
// re-encodes it, so two spellings of the same value (padding, whitespace)
// compare equal and a malformed value is reported up front.
func normalizeScValKeys(values []string) (map[string]bool, error) {
	if len(values) == 0 {
		return nil, nil
	}
	set := make(map[string]bool, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		var key xdr.ScVal
		if err := xdr.SafeUnmarshalBase64(value, &key); err != nil {
			return nil, fmt.Errorf("invalid --key %q: want a base64 XDR ScVal: %w", value, err)
		}
		canonical, err := xdr.MarshalBase64(key)
		if err != nil {
			return nil, fmt.Errorf("invalid --key %q: %w", value, err)
		}
		set[canonical] = true
	}
	if len(set) == 0 {
		return nil, nil
	}
	return set, nil
}

// matchesKey reports whether a change passes the --key filter. Only contract
// data entries carry an ScVal key, so every other entry type is rejected
// while the filter is set.
func (s *StorageChangeSource) matchesKey(change *xdr.LedgerEntryChange) (bool, error) {
	if len(s.keys) == 0 {
		return true, nil
	}
	key, err := change.LedgerKey()
	if err != nil {
		return false, fmt.Errorf("reading ledger key: %w", err)
	}
	if key.Type != xdr.LedgerEntryTypeContractData || key.ContractData == nil {
		return false, nil
	}
	encoded, err := xdr.MarshalBase64(key.ContractData.Key)
	if err != nil {
		return false, fmt.Errorf("encoding storage key: %w", err)
	}
	return s.keys[encoded], nil
}

func normalizeSet(values []string, allowed ...string) (map[string]bool, error) {
	if len(values) == 0 {
		return nil, nil
	}

	valid := make(map[string]bool, len(allowed))
	for _, value := range allowed {
		valid[value] = true
	}

	set := make(map[string]bool, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			continue
		}
		if !valid[value] {
			return nil, fmt.Errorf("unknown value %q (want one of %s)", value, strings.Join(allowed, ", "))
		}
		set[value] = true
	}
	if len(set) == 0 {
		return nil, nil
	}
	return set, nil
}

// Name implements Source.
func (s *StorageChangeSource) Name() string { return "storage_changes" }

// Rewind implements Rewinder, repositioning a fresh fetch at ledger.
func (s *StorageChangeSource) Rewind(ledger uint32) {
	s.query.StartLedger = ledger
	s.tx.Rewind(ledger)
	s.entryState = make(map[string]string)
	s.keyDurability = make(map[string]string)
}

// CursorLedger implements Source.
func (s *StorageChangeSource) CursorLedger(cursor string) (uint32, bool) {
	return s.tx.CursorLedger(cursor)
}

// Fetch implements Source.
func (s *StorageChangeSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	batch, err := s.tx.Fetch(ctx, cursor)
	if err != nil {
		return Batch{}, err
	}

	out := Batch{
		Records:    make([]Record, 0, len(batch.Records)),
		NextCursor: batch.NextCursor,
		Latest:     batch.Latest, LatestCloseTime: batch.LatestCloseTime,
		Oldest: batch.Oldest,
		Full:   batch.Full,
	}
	for i := range batch.Records {
		tx := batch.Records[i].Transaction
		if tx == nil {
			continue
		}
		changes, err := s.extract(&batch.Records[i])
		if err != nil {
			return Batch{}, fmt.Errorf("storage change source: transaction %s: %w", tx.Hash, err)
		}
		out.Records = append(out.Records, changes...)
	}
	return out, nil
}

// extract decodes one transaction's metadata and returns the mutations that
// pass the query filters.
func (s *StorageChangeSource) extract(record *Record) ([]Record, error) {
	tx := record.Transaction
	if tx == nil {
		return nil, nil
	}
	if tx.ResultMetaXDR == "" {
		return nil, nil
	}

	var meta xdr.TransactionMeta
	if err := xdr.SafeUnmarshalBase64(tx.ResultMetaXDR, &meta); err != nil {
		if s.query.SkipUnknownMeta && isUnknownMetaVersion(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("decoding result meta: %w", err)
	}

	groups, err := metaChanges(&meta)
	if err != nil {
		if s.query.SkipUnknownMeta && isUnknownMetaVersion(err) {
			return nil, nil
		}
		return nil, err
	}
	s.recordDurability(groups)

	var records []Record
	transactionState := make(map[string]string)
	touched := make(map[string]bool)
	for _, group := range groups {
		for i := range group {
			change := &group[i]
			if change.Type == xdr.LedgerEntryChangeTypeLedgerEntryState {
				entry, ok := change.GetLedgerEntry()
				if !ok {
					continue
				}
				key, err := change.LedgerKey()
				if err != nil {
					return nil, fmt.Errorf("reading state ledger key: %w", err)
				}
				keyXDR, err := key.MarshalBinaryBase64()
				if err != nil {
					return nil, fmt.Errorf("encoding state ledger key: %w", err)
				}
				entryXDR, err := xdr.MarshalBase64(entry)
				if err != nil {
					return nil, fmt.Errorf("encoding state ledger entry: %w", err)
				}
				if !touched[keyXDR] {
					transactionState[keyXDR] = entryXDR
				}
				if _, exists := s.entryState[keyXDR]; !exists {
					s.entryState[keyXDR] = entryXDR
				}
				continue
			}

			payload, ok, err := storageChangePayload(change)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			previous, found := transactionState[payload.KeyXDR]
			if found {
				delete(transactionState, payload.KeyXDR)
			} else {
				previous, found = s.entryState[payload.KeyXDR]
			}
			if found {
				payload.PreviousEntryXDR = previous
			}
			touched[payload.KeyXDR] = true
			if payload.ChangeType == StorageChangeRemoved {
				delete(s.entryState, payload.KeyXDR)
			} else if payload.EntryXDR != "" {
				s.entryState[payload.KeyXDR] = payload.EntryXDR
			}
			if !s.matches(payload) {
				continue
			}
			if ok, err := s.matchesKey(change); err != nil {
				return nil, err
			} else if !ok {
				continue
			}
			if payload.EntryType == StorageEntryTTL && payload.EntryXDR != "" {
				var entry xdr.LedgerEntry
				if err := xdr.SafeUnmarshalBase64(payload.EntryXDR, &entry); err == nil && entry.Data.Ttl != nil {
					payload.LiveUntilLedger = uint32(entry.Data.Ttl.LiveUntilLedgerSeq)
					if payload.LiveUntilLedger > record.Sequence {
						payload.RemainingTTL = payload.LiveUntilLedger - record.Sequence
					}
					threshold := s.thresholds.forDurability(s.keyDurability[payload.KeyHash])
					payload.TTLWarningThreshold = threshold
					payload.TTLWarning = threshold > 0 && payload.RemainingTTL < threshold
				}
			}

			id := fmt.Sprintf("%010d-%06d-%06d", record.Sequence, tx.Index, len(records))
			records = append(records, Record{
				ID:            id,
				Sequence:      record.Sequence,
				Time:          record.Time,
				Kind:          KindStorageChange,
				StorageChange: payload,
			})
		}
	}
	return records, nil
}

// isUnknownMetaVersion reports whether err is a meta-version failure that
// --skip-unknown-meta may skip: an XDR union with a switch value the SDK does
// not know, or the explicit unsupported-version error from metaChanges.
func isUnknownMetaVersion(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "union TransactionMeta has invalid V") ||
		strings.Contains(msg, "unsupported transaction meta version")
}

// recordDurability remembers the durability of every contract data or code
// key in a transaction so TTL records can select a durability-specific
// threshold. TTL entries identify their target only by key hash, which is the
// SHA-256 of the target's LedgerKey XDR.
func (s *StorageChangeSource) recordDurability(groups [][]xdr.LedgerEntryChange) {
	for _, group := range groups {
		for i := range group {
			key, err := group[i].LedgerKey()
			if err != nil {
				continue
			}
			durability := ""
			switch key.Type {
			case xdr.LedgerEntryTypeContractData:
				if key.ContractData == nil {
					continue
				}
				switch key.ContractData.Durability {
				case xdr.ContractDataDurabilityPersistent:
					durability = "persistent"
				case xdr.ContractDataDurabilityTemporary:
					durability = "temporary"
				}
			case xdr.LedgerEntryTypeContractCode:
				durability = "persistent"
			default:
				continue
			}
			if durability == "" {
				continue
			}
			raw, err := key.MarshalBinary()
			if err != nil {
				continue
			}
			sum := sha256.Sum256(raw)
			s.keyDurability[hex.EncodeToString(sum[:])] = durability
		}
	}
}

// metaChanges returns the ledger entry change groups of a transaction in
// application order: before, per operation, then after.
func metaChanges(meta *xdr.TransactionMeta) ([][]xdr.LedgerEntryChange, error) {
	var opGroups [][]xdr.LedgerEntryChange

	switch meta.V {
	case 0:
		if meta.Operations == nil {
			return nil, nil
		}
		for _, op := range *meta.Operations {
			opGroups = append(opGroups, op.Changes)
		}
		return opGroups, nil
	case 1:
		if meta.V1 == nil {
			return nil, fmt.Errorf("transaction meta version 1 has no body")
		}
		groups := [][]xdr.LedgerEntryChange{meta.V1.TxChanges}
		for _, op := range meta.V1.Operations {
			groups = append(groups, op.Changes)
		}
		return groups, nil
	case 2:
		if meta.V2 == nil {
			return nil, fmt.Errorf("transaction meta version 2 has no body")
		}
		groups := [][]xdr.LedgerEntryChange{meta.V2.TxChangesBefore}
		for _, op := range meta.V2.Operations {
			groups = append(groups, op.Changes)
		}
		return append(groups, meta.V2.TxChangesAfter), nil
	case 3:
		if meta.V3 == nil {
			return nil, fmt.Errorf("transaction meta version 3 has no body")
		}
		groups := [][]xdr.LedgerEntryChange{meta.V3.TxChangesBefore}
		for _, op := range meta.V3.Operations {
			groups = append(groups, op.Changes)
		}
		return append(groups, meta.V3.TxChangesAfter), nil
	case 4:
		if meta.V4 == nil {
			return nil, fmt.Errorf("transaction meta version 4 has no body")
		}
		groups := [][]xdr.LedgerEntryChange{meta.V4.TxChangesBefore}
		for _, op := range meta.V4.Operations {
			groups = append(groups, op.Changes)
		}
		return append(groups, meta.V4.TxChangesAfter), nil
	default:
		return nil, fmt.Errorf("unsupported transaction meta version %d", meta.V)
	}
}

func storageChangePayload(change *xdr.LedgerEntryChange) (*StorageChange, bool, error) {
	payload := &StorageChange{ChangeType: changeTypeName(change.Type)}

	key, err := change.LedgerKey()
	if err != nil {
		return nil, false, fmt.Errorf("reading ledger key: %w", err)
	}
	switch key.Type {
	case xdr.LedgerEntryTypeContractData:
		payload.EntryType = StorageEntryContractData
		payload.ContractID, err = key.ContractData.Contract.String()
		if err != nil {
			return nil, false, fmt.Errorf("encoding contract address: %w", err)
		}
		switch key.ContractData.Durability {
		case xdr.ContractDataDurabilityPersistent:
			payload.Durability = "persistent"
		case xdr.ContractDataDurabilityTemporary:
			payload.Durability = "temporary"
		}
	case xdr.LedgerEntryTypeContractCode:
		payload.EntryType = StorageEntryContractCode
		payload.WASMHash = hex.EncodeToString(key.ContractCode.Hash[:])
	case xdr.LedgerEntryTypeTtl:
		payload.EntryType = StorageEntryTTL
		payload.KeyHash = hex.EncodeToString(key.Ttl.KeyHash[:])
	default:
		return nil, false, nil
	}

	if payload.ChangeType == "" {
		return nil, false, fmt.Errorf("unsupported ledger entry change type %d", change.Type)
	}

	keyXDR, err := key.MarshalBinaryBase64()
	if err != nil {
		return nil, false, fmt.Errorf("encoding ledger key: %w", err)
	}
	payload.KeyXDR = keyXDR

	if entry, ok := change.GetLedgerEntry(); ok {
		entryXDR, err := xdr.MarshalBase64(entry)
		if err != nil {
			return nil, false, fmt.Errorf("encoding ledger entry: %w", err)
		}
		payload.EntryXDR = entryXDR
	}

	changeXDR, err := change.MarshalBinaryBase64()
	if err != nil {
		return nil, false, fmt.Errorf("encoding ledger entry change: %w", err)
	}
	payload.ChangeXDR = changeXDR

	return payload, true, nil
}

func changeTypeName(t xdr.LedgerEntryChangeType) string {
	switch t {
	case xdr.LedgerEntryChangeTypeLedgerEntryCreated:
		return StorageChangeCreated
	case xdr.LedgerEntryChangeTypeLedgerEntryUpdated:
		return StorageChangeUpdated
	case xdr.LedgerEntryChangeTypeLedgerEntryRemoved:
		return StorageChangeRemoved
	case xdr.LedgerEntryChangeTypeLedgerEntryRestored:
		return StorageChangeRestored
	default:
		return ""
	}
}

func (s *StorageChangeSource) matches(change *StorageChange) bool {
	if len(s.changes) > 0 && !s.changes[change.ChangeType] {
		return false
	}
	if len(s.entries) > 0 && !s.entries[change.EntryType] {
		return false
	}
	if len(s.query.ContractIDs) > 0 {
		for _, id := range s.query.ContractIDs {
			if id == change.ContractID {
				return true
			}
		}
		return false
	}
	return true
}
