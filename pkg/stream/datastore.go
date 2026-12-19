package stream

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/support/compressxdr"
	"github.com/stellar/go-stellar-sdk/support/datastore"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// DatastoreKind selects which records a DatastoreSource extracts from
// LedgerCloseMeta batches.
type DatastoreKind int

const (
	// DatastoreEvents extracts contract events, with the same record IDs
	// the RPC getEvents path produces.
	DatastoreEvents DatastoreKind = iota
	// DatastoreLedgers emits one ledger record per LedgerCloseMeta.
	DatastoreLedgers
	// DatastoreTransactions emits one transaction record per transaction.
	DatastoreTransactions
)

// DatastoreConfig configures a SEP-54 ledger metadata datastore source.
type DatastoreConfig struct {
	// URL is the store location: file:///path, s3://bucket/prefix or
	// gs://bucket/prefix. A bare filesystem path is treated as file://.
	URL string
	// Kind selects the records to extract.
	Kind DatastoreKind
	// StartLedger is where a fresh stream begins.
	StartLedger uint32
	// ContractIDs and EventTypes filter DatastoreEvents records the same
	// way the RPC event query does. Empty means no filtering.
	ContractIDs []string
	EventTypes  []string
}

// DatastoreSource streams records from a SEP-54 ledger metadata store
// (Galexie output: LedgerCloseMetaBatch objects, zstd-compressed), for
// backfill beyond RPC retention. It implements Source; pair it with a live
// RPC source through HandoverSource for a gap-free transition.
//
// One batch object is held in memory at a time. The cursor is the next
// ledger sequence to read, as a decimal string.
type DatastoreSource struct {
	store  datastore.DataStore
	schema datastore.DataStoreSchema
	cfg    DatastoreConfig
}

// NewDatastoreSource opens the store at cfg.URL and reads its manifest
// (.config.json) to learn the object layout.
func NewDatastoreSource(ctx context.Context, cfg DatastoreConfig) (*DatastoreSource, error) {
	store, err := openDatastore(ctx, cfg.URL)
	if err != nil {
		return nil, err
	}
	schema, err := datastore.LoadSchema(ctx, store, datastore.DataStoreConfig{})
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("datastore %s: %w", cfg.URL, err)
	}
	if schema.LedgersPerFile == 0 {
		_ = store.Close()
		return nil, fmt.Errorf("datastore %s: manifest reports zero ledgers per file", cfg.URL)
	}
	return &DatastoreSource{store: store, schema: schema, cfg: cfg}, nil
}

// openDatastore maps a store URL onto the SDK's datastore implementations,
// which own the S3/GCS signing and credential handling.
func openDatastore(ctx context.Context, rawURL string) (datastore.DataStore, error) {
	if strings.TrimSpace(rawURL) == "" {
		return nil, fmt.Errorf("datastore URL is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parsing datastore URL %q: %w", rawURL, err)
	}
	switch parsed.Scheme {
	case "", "file":
		path := parsed.Path
		if parsed.Scheme == "" {
			path = rawURL
		}
		return datastore.NewDataStore(ctx, datastore.DataStoreConfig{
			Type:   "Filesystem",
			Params: map[string]string{"destination_path": path},
		})
	case "s3":
		return datastore.NewDataStore(ctx, datastore.DataStoreConfig{
			Type:   "S3",
			Params: map[string]string{"destination_bucket_path": strings.TrimPrefix(rawURL, "s3://")},
		})
	case "gs", "gcs":
		return datastore.NewDataStore(ctx, datastore.DataStoreConfig{
			Type:   "GCS",
			Params: map[string]string{"destination_bucket_path": strings.TrimPrefix(strings.TrimPrefix(rawURL, "gs://"), "gcs://")},
		})
	default:
		return nil, fmt.Errorf("unsupported datastore URL scheme %q: want file://, s3:// or gs://", parsed.Scheme)
	}
}

// Name implements Source.
func (s *DatastoreSource) Name() string { return "datastore" }

// Close releases the underlying store.
func (s *DatastoreSource) Close() error { return s.store.Close() }

// CursorLedger implements Source.
func (s *DatastoreSource) CursorLedger(cursor string) (uint32, bool) {
	n, err := strconv.ParseUint(cursor, 10, 32)
	if err != nil || n == 0 {
		return 0, false
	}
	return uint32(n), true
}

// Fetch implements Source. Each call reads the one batch object covering
// the cursor ledger. A missing object means the store has not published
// that far yet: an empty, non-full batch, so a following stream polls
// instead of erroring.
func (s *DatastoreSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	next := s.cfg.StartLedger
	if cursor != "" {
		parsed, ok := s.CursorLedger(cursor)
		if !ok {
			return Batch{}, fmt.Errorf("datastore: invalid cursor %q", cursor)
		}
		next = parsed
	}
	if next == 0 {
		next = 1
	}
	key := s.schema.GetObjectKeyFromSequenceNumber(next)
	rc, _, err := s.store.GetFile(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, os.ErrNotExist) {
			return Batch{NextCursor: strconv.FormatUint(uint64(next), 10)}, nil
		}
		return Batch{}, fmt.Errorf("datastore: reading %s: %w", key, err)
	}
	defer func() { _ = rc.Close() }()

	var batch xdr.LedgerCloseMetaBatch
	if _, err := compressxdr.NewXDRDecoder(&compressxdr.ZstdCompressor{}, &batch).ReadFrom(rc); err != nil {
		return Batch{}, fmt.Errorf("datastore: decoding %s as zstd LedgerCloseMetaBatch: %w", key, err)
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}

	records := make([]Record, 0, len(batch.LedgerCloseMetas))
	for i := range batch.LedgerCloseMetas {
		meta := &batch.LedgerCloseMetas[i]
		if meta.LedgerSequence() < next {
			continue
		}
		records = append(records, s.recordsFromMeta(meta)...)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })

	end := uint32(batch.EndSequence)
	return Batch{
		Records:    records,
		NextCursor: strconv.FormatUint(uint64(end)+1, 10),
		Latest:     end,
		Oldest:     uint32(batch.StartSequence),
		// More batch objects may already be published; keep draining
		// without waiting for the poll interval. A missing next object
		// returns the empty batch above and stops the drain.
		Full: true,
	}, nil
}

// recordsFromMeta extracts the configured record kind from one
// LedgerCloseMeta, using the same record IDs as the RPC paths so
// de-duplication works across the datastore/RPC handover.
func (s *DatastoreSource) recordsFromMeta(meta *xdr.LedgerCloseMeta) []Record {
	seq := meta.LedgerSequence()
	switch s.cfg.Kind {
	case DatastoreLedgers:
		headerXDR, err := xdr.MarshalBase64(meta.LedgerHeaderHistoryEntry())
		if err != nil {
			return nil
		}
		metaXDR, err := xdr.MarshalBase64(*meta)
		if err != nil {
			return nil
		}
		hash := meta.LedgerHash()
		return []Record{{
			ID:       fmt.Sprintf("%010d", seq),
			Sequence: seq,
			Time:     meta.ClosedAt(),
			Kind:     KindLedger,
			Close: &LedgerClose{
				Hash:        hex.EncodeToString(hash[:]),
				HeaderXDR:   headerXDR,
				MetadataXDR: metaXDR,
			},
		}}
	case DatastoreTransactions:
		envelopes := meta.TransactionEnvelopes()
		records := make([]Record, 0, meta.CountTransactions())
		for i := 0; i < meta.CountTransactions(); i++ {
			pair := meta.TransactionResultPair(i)
			hash := meta.TransactionHash(i)
			tx := &Transaction{
				Hash:       hex.EncodeToString(hash[:]),
				Index:      uint32(i), //nolint:gosec // index within one ledger
				Successful: pair.Result.Result.Code == xdr.TransactionResultCodeTxSuccess,
			}
			if i < len(envelopes) {
				if encoded, err := xdr.MarshalBase64(envelopes[i]); err == nil {
					tx.EnvelopeXDR = encoded
				}
			}
			if encoded, err := xdr.MarshalBase64(pair.Result); err == nil {
				tx.ResultXDR = encoded
			}
			if encoded, err := xdr.MarshalBase64(meta.TxApplyProcessing(i)); err == nil {
				tx.ResultMetaXDR = encoded
			}
			if !tx.Successful {
				tx.ErrorCode, tx.FailureReason, tx.FailedOpIndex, tx.FailedOpType = failureSummary(tx.ResultXDR)
			}
			records = append(records, Record{
				ID:          fmt.Sprintf("%010d-%07d", seq, i),
				Sequence:    seq,
				Time:        meta.ClosedAt(),
				Kind:        KindTransaction,
				Transaction: tx,
			})
		}
		return records
	default: // DatastoreEvents
		extracted := ExtractEventsFromLedgerCloseMetaStandard(meta)
		records := make([]Record, 0, len(extracted))
		for _, record := range extracted {
			if len(s.cfg.ContractIDs) > 0 && !containsString(s.cfg.ContractIDs, record.Event.ContractID) {
				continue
			}
			if len(s.cfg.EventTypes) > 0 && !containsString(s.cfg.EventTypes, record.Event.Type) {
				continue
			}
			// The RPC getEvents ID is the SEP-35 cursor for the event;
			// use the identical form so the tailer's high-water mark
			// compares datastore and RPC records in one ordering.
			record.ID = protocol.Cursor{
				Ledger: seq,
				Tx:     record.Event.TxIndex,
				Op:     record.Event.OpIndex,
				Event:  record.Event.EventIndex,
			}.String()
			records = append(records, record)
		}
		return records
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// HandoverSource streams from an archive Source (typically a
// DatastoreSource) until it reaches the live source's retention floor,
// then hands over to the live source with no gap and no duplicates:
// archive records at or after the floor are held back, and the live
// source is constructed starting exactly at the floor.
//
// Archive-phase cursors are prefixed "ds:" so a resumed run knows which
// side of the handover it was on; the handover itself is recorded as the
// cursor "live", after which live cursors pass through unchanged.
type HandoverSource struct {
	archive     Source
	newLive     func(startLedger uint32) (Source, error)
	liveOldest  func(ctx context.Context) (uint32, error)
	startLedger uint32

	mu     sync.Mutex
	oldest uint32
	live   Source
}

// NewHandoverSource builds a HandoverSource. liveOldest reports the live
// source's oldest retained ledger (for RPC, getHealth's oldestLedger);
// newLive constructs the live source positioned at a ledger.
func NewHandoverSource(archive Source, startLedger uint32,
	liveOldest func(ctx context.Context) (uint32, error),
	newLive func(startLedger uint32) (Source, error)) *HandoverSource {
	return &HandoverSource{archive: archive, startLedger: startLedger, liveOldest: liveOldest, newLive: newLive}
}

// Name implements Source.
func (h *HandoverSource) Name() string { return h.archive.Name() + "+live" }

// Rewind implements Rewinder: the next Fetch starts again from the
// datastore at ledger. This is the --gap-strategy datastore recovery path.
func (h *HandoverSource) Rewind(ledger uint32) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.startLedger = ledger
	h.oldest = 0
	h.live = nil
}

// CursorLedger implements Source.
func (h *HandoverSource) CursorLedger(cursor string) (uint32, bool) {
	if rest, ok := strings.CutPrefix(cursor, "ds:"); ok {
		n, err := strconv.ParseUint(rest, 10, 32)
		if err != nil {
			return 0, false
		}
		return uint32(n), true
	}
	h.mu.Lock()
	live := h.live
	h.mu.Unlock()
	if live != nil {
		return live.CursorLedger(cursor)
	}
	return 0, false
}

func (h *HandoverSource) floor(ctx context.Context) (uint32, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.oldest != 0 {
		return h.oldest, nil
	}
	oldest, err := h.liveOldest(ctx)
	if err != nil {
		return 0, fmt.Errorf("handover: reading live retention floor: %w", err)
	}
	h.oldest = oldest
	return oldest, nil
}

func (h *HandoverSource) liveSource(start uint32) (Source, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.live != nil {
		return h.live, nil
	}
	live, err := h.newLive(start)
	if err != nil {
		return nil, err
	}
	h.live = live
	return live, nil
}

// Fetch implements Source.
func (h *HandoverSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	if cursor != "" && cursor != "live" && !strings.HasPrefix(cursor, "ds:") {
		// A live-phase cursor from an earlier run.
		live, err := h.liveSource(h.startLedger)
		if err != nil {
			return Batch{}, err
		}
		return live.Fetch(ctx, cursor)
	}

	oldest, err := h.floor(ctx)
	if err != nil {
		return Batch{}, err
	}

	archiveCursor := ""
	next := h.startLedger
	if rest, ok := strings.CutPrefix(cursor, "ds:"); ok {
		archiveCursor = rest
		if n, err := strconv.ParseUint(rest, 10, 32); err == nil {
			next = uint32(n)
		}
	}
	if cursor == "live" || next >= oldest {
		live, err := h.liveSource(oldest)
		if err != nil {
			return Batch{}, err
		}
		return live.Fetch(ctx, "")
	}

	batch, err := h.archive.Fetch(ctx, archiveCursor)
	if err != nil {
		return Batch{}, err
	}
	if len(batch.Records) == 0 && !batch.Full {
		// The store has not published up to the live floor: records
		// between here and the floor would be missed. Report the gap
		// rather than silently jumping to live.
		return Batch{}, &GapError{Source: h.Name(), From: next, Oldest: oldest}
	}
	kept := batch.Records[:0]
	for _, record := range batch.Records {
		if record.Sequence < oldest {
			kept = append(kept, record)
		}
	}
	batch.Records = kept
	if batch.NextCursor != "" {
		if n, err := strconv.ParseUint(batch.NextCursor, 10, 32); err == nil && uint32(n) >= oldest {
			batch.NextCursor = "live"
			return batch, nil
		}
		batch.NextCursor = "ds:" + batch.NextCursor
	}
	return batch, nil
}
