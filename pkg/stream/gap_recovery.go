package stream

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/stellar/go-stellar-sdk/toid"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// GapStrategy selects what a stream does when retention has pruned records.
type GapStrategy string

const (
	// GapFail stops the stream with a *GapError. This is the default and
	// preserves prism's promise never to pass over a gap silently.
	GapFail GapStrategy = "fail"
	// GapResume skips the pruned range, restarts at the oldest ledger the
	// server still retains, and keeps streaming. The missed range is reported
	// through Stats and, when configured, the OnGap callback.
	GapResume GapStrategy = "resume"
	// GapArchive backfills the pruned range from a Stellar History Archive,
	// emits those records, then resumes live RPC polling from the oldest
	// ledger the server still retains. It requires ArchiveGapRecoveryProvider.
	GapArchive GapStrategy = "archive"
)

// ParseGapStrategy validates a user-supplied strategy name.
func ParseGapStrategy(value string) (GapStrategy, error) {
	switch GapStrategy(strings.ToLower(strings.TrimSpace(value))) {
	case "", GapFail:
		return GapFail, nil
	case GapResume:
		return GapResume, nil
	case GapArchive:
		return GapArchive, nil
	default:
		return "", fmt.Errorf(
			"unknown gap strategy %q; expected %q, %q or %q", value, GapFail, GapResume, GapArchive)
	}
}

// ArchiveGapRecoveryProvider retrieves missing ledgers from a Stellar History
// Archive and converts them into stream records. ArchiveURL accepts an
// http(s):// URL, a file:// URL, or a plain filesystem path.
type ArchiveGapRecoveryProvider struct {
	// ArchiveURL is the base URL or filesystem path of the history archive.
	ArchiveURL string
	// Client fetches archive checkpoints over HTTP. A nil value uses a client
	// with a 30-second timeout.
	Client *http.Client
	// Extract converts one LedgerCloseMeta into records. A nil value emits one
	// KindLedger record per ledger, which is the canonical representation for
	// a generic stream. Use UseEventRecords for an event stream.
	Extract func(xdr.LedgerCloseMeta) ([]Record, error)
}

// NewArchiveGapRecoveryProvider returns a provider for archiveURL. An optional
// HTTP client may be supplied; otherwise a 30-second client is used.
func NewArchiveGapRecoveryProvider(archiveURL string, clients ...*http.Client) *ArchiveGapRecoveryProvider {
	client := &http.Client{Timeout: 30 * time.Second}
	if len(clients) > 0 && clients[0] != nil {
		client = clients[0]
	}
	return &ArchiveGapRecoveryProvider{
		ArchiveURL: strings.TrimRight(strings.TrimSpace(archiveURL), "/"),
		Client:     client,
	}
}

// Name identifies the provider in diagnostics.
func (p *ArchiveGapRecoveryProvider) Name() string { return "archive" }

// UseEventRecords makes the provider extract Soroban events from each archived
// ledger rather than emitting one ledger record. It is what an events stream
// wants, because the backfilled records must have the same shape as live ones.
func (p *ArchiveGapRecoveryProvider) UseEventRecords() {
	p.Extract = func(meta xdr.LedgerCloseMeta) ([]Record, error) {
		records := ExtractEventsFromLedgerCloseMeta(&meta)
		eventIndex := make(map[uint32]int)
		for i := range records {
			record := &records[i]
			if record.Event == nil {
				continue
			}
			tx := record.Event.TxIndex
			evt := eventIndex[tx]
			eventIndex[tx]++
			record.ID = toidCursorID(record.Sequence, tx, record.Event.OpIndex, uint32(evt)) //nolint:gosec // event index is bounded by ledger contents
		}
		return records, nil
	}
}

// toidCursorID renders the same 019d-010d cursor that Soroban RPC uses, so
// archive records sort correctly against live RPC records.
func toidCursorID(ledger, tx, op, event uint32) string {
	return fmt.Sprintf("%019d-%010d",
		toid.New(int32(ledger), int32(tx), int32(op)).ToInt64(), event) //nolint:gosec // ledger and transaction indexes fit TOIDs
}

// DetectGap extracts a *GapError from err, which is how an RPC retention gap
// reaches the recovery provider.
func (p *ArchiveGapRecoveryProvider) DetectGap(err error) (*GapError, bool) {
	var gap *GapError
	if errors.As(err, &gap) && gap != nil {
		return gap, true
	}
	return nil, false
}

// MissingRange returns the inclusive ledger range [from, to] that a gap
// describes. The stream had reached gap.From and the server's oldest retained
// ledger is gap.Oldest, so the missing ledgers end immediately before it.
func (p *ArchiveGapRecoveryProvider) MissingRange(gap *GapError) (from, to uint32, err error) {
	if gap == nil {
		return 0, 0, fmt.Errorf("archive gap recovery: gap is nil")
	}
	if gap.Oldest == 0 {
		return 0, 0, fmt.Errorf("archive gap recovery: gap has no retention floor: %w", gap)
	}
	if gap.From >= gap.Oldest {
		return 0, 0, fmt.Errorf("archive gap recovery: no missing ledgers in %w", gap)
	}
	return gap.From, gap.Oldest - 1, nil
}

// Recover backfills the range described by gap and returns its records in
// ascending ID order.
func (p *ArchiveGapRecoveryProvider) Recover(ctx context.Context, gap *GapError) ([]Record, error) {
	from, to, err := p.MissingRange(gap)
	if err != nil {
		return nil, err
	}
	return p.RecoverRange(ctx, from, to)
}

// FetchLedger returns the records for one archived ledger.
func (p *ArchiveGapRecoveryProvider) FetchLedger(ctx context.Context, seq uint32) ([]Record, error) {
	return p.RecoverRange(ctx, seq, seq)
}

// RecoverRange fetches every ledger in the inclusive range [from, to] from the
// archive and returns the records in ascending ID order.
func (p *ArchiveGapRecoveryProvider) RecoverRange(ctx context.Context, from, to uint32) ([]Record, error) {
	if strings.TrimSpace(p.ArchiveURL) == "" {
		return nil, fmt.Errorf("archive gap recovery: archive URL is empty")
	}
	if from > to {
		return nil, fmt.Errorf("archive gap recovery: invalid range %d-%d", from, to)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	startCheckpoint := from | 0x3f
	endCheckpoint := to | 0x3f
	var records []Record
	for checkpoint := startCheckpoint; ; {
		metas, err := p.fetchCheckpoint(ctx, checkpoint)
		if err != nil {
			return nil, err
		}
		for _, meta := range metas {
			seq := meta.LedgerSequence()
			if seq < from || seq > to {
				continue
			}
			extracted, err := p.recordsForMeta(meta)
			if err != nil {
				return nil, fmt.Errorf("archive ledger %d: %w", seq, err)
			}
			records = append(records, extracted...)
		}
		if checkpoint >= endCheckpoint || checkpoint > ^uint32(0)-64 {
			break
		}
		checkpoint += 64
	}
	sortRecords(records)
	return records, nil
}

func (p *ArchiveGapRecoveryProvider) recordsForMeta(meta xdr.LedgerCloseMeta) ([]Record, error) {
	if p.Extract != nil {
		return p.Extract(meta)
	}
	return []Record{ledgerCloseMetaRecord(meta)}, nil
}

func ledgerCloseMetaRecord(meta xdr.LedgerCloseMeta) Record {
	seq := meta.LedgerSequence()
	headerXDR, headerErr := xdr.MarshalBase64(meta.LedgerHeaderHistoryEntry())
	metaXDR, metaErr := xdr.MarshalBase64(meta)
	hash := meta.LedgerHash()
	return Record{
		ID:       toidCursorID(seq, 0, 0, 0),
		Sequence: seq,
		Time:     meta.ClosedAt(),
		Kind:     KindLedger,
		Close: &LedgerClose{
			Hash:        hex.EncodeToString(hash[:]),
			HeaderXDR:   base64OrEmpty(headerXDR, headerErr),
			MetadataXDR: base64OrEmpty(metaXDR, metaErr),
		},
	}
}

func base64OrEmpty(value string, err error) string {
	if err != nil {
		return ""
	}
	return value
}

func (p *ArchiveGapRecoveryProvider) fetchCheckpoint(ctx context.Context, checkpoint uint32) ([]xdr.LedgerCloseMeta, error) {
	var lastErr error
	for _, relPath := range archiveCheckpointPaths(checkpoint) {
		reader, err := p.openArchiveResource(ctx, relPath)
		if err != nil {
			lastErr = err
			continue
		}
		metas, parseErr := parseArchiveCheckpoint(reader)
		_ = reader.Close()
		if parseErr != nil {
			return nil, fmt.Errorf("archive checkpoint %08x: decoding %s: %w", checkpoint, relPath, parseErr)
		}
		return metas, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("not found")
	}
	return nil, fmt.Errorf("archive checkpoint %08x not found: %w", checkpoint, lastErr)
}

func archiveCheckpointPaths(checkpoint uint32) []string {
	dir1 := fmt.Sprintf("%02x", uint8(checkpoint>>24))
	dir2 := fmt.Sprintf("%02x", uint8(checkpoint>>16))
	dir3 := fmt.Sprintf("%02x", uint8(checkpoint>>8))
	return []string{
		fmt.Sprintf("history/%s/%s/%s/history-%08x.xdr.gz", dir1, dir2, dir3, checkpoint),
		fmt.Sprintf("ledger/%s/%s/%s/ledger-%08x.xdr.gz", dir1, dir2, dir3, checkpoint),
		fmt.Sprintf("%s/%s/%s/history-%08x.xdr.gz", dir1, dir2, dir3, checkpoint),
		fmt.Sprintf("history-%08x.xdr.gz", checkpoint),
	}
}

func (p *ArchiveGapRecoveryProvider) openArchiveResource(ctx context.Context, relPath string) (io.ReadCloser, error) {
	if strings.HasPrefix(p.ArchiveURL, "http://") || strings.HasPrefix(p.ArchiveURL, "https://") {
		client := p.Client
		if client == nil {
			client = http.DefaultClient
		}
		target := p.ArchiveURL + "/" + relPath
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, resp.Status)
		}
		return resp.Body, nil
	}

	localDir := p.ArchiveURL
	if strings.HasPrefix(localDir, "file://") {
		parsed, err := url.Parse(localDir)
		if err == nil {
			localDir = parsed.Path
		} else {
			localDir = strings.TrimPrefix(localDir, "file://")
		}
	}
	return os.Open(filepath.Join(localDir, relPath))
}

func parseArchiveCheckpoint(reader io.Reader) ([]xdr.LedgerCloseMeta, error) {
	gz, err := gzip.NewReader(reader)
	if err != nil {
		return nil, fmt.Errorf("decompressing gzip: %w", err)
	}
	defer gz.Close()
	data, err := io.ReadAll(gz)
	if err != nil {
		return nil, fmt.Errorf("reading decompressed data: %w", err)
	}
	if len(data) == 0 {
		return nil, nil
	}

	stream := xdr.NewStream(io.NopCloser(bytes.NewReader(data)))
	var metas []xdr.LedgerCloseMeta
	for {
		var meta xdr.LedgerCloseMeta
		if err := stream.ReadOne(&meta); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if len(metas) == 0 {
				return parseUnframedArchiveCheckpoint(data)
			}
			return nil, fmt.Errorf("reading framed XDR: %w", err)
		}
		metas = append(metas, meta)
	}
	if len(metas) > 0 {
		return metas, nil
	}
	return parseUnframedArchiveCheckpoint(data)
}

func parseUnframedArchiveCheckpoint(data []byte) ([]xdr.LedgerCloseMeta, error) {
	reader := bytes.NewReader(data)
	var metas []xdr.LedgerCloseMeta
	for reader.Len() > 0 {
		var meta xdr.LedgerCloseMeta
		if _, err := xdr.Unmarshal(reader, &meta); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("unframed XDR unmarshal: %w", err)
		}
		metas = append(metas, meta)
	}
	return metas, nil
}

// Rewinder is implemented by a Source that can be repositioned after a
// retention gap. Without it, GapResume cannot recover safely and the stream
// fails as it would under GapFail.
type Rewinder interface {
	// Rewind makes the next Fetch start at ledger. The next call to Fetch
	// should use an empty cursor.
	Rewind(ledger uint32)
}

// GapEvent reports a detected retention gap and what the recovery policy
// decided to do about it.
type GapEvent struct {
	// Gap describes the records that cannot be recovered.
	Gap *GapError
	// Strategy is the policy that handled the gap.
	Strategy GapStrategy
	// Recovered is true when the stream was repositioned and will continue.
	// It is false when the run is stopping.
	Recovered bool
	// Backfilled counts records recovered from a history archive. It is zero
	// for the fail and resume strategies.
	Backfilled int
}

// GapRecovery applies a GapStrategy to detected retention gaps.
//
// A zero value behaves like GapFail. GapRecovery is not safe for concurrent
// use; a Tailer drives it from one goroutine.
type GapRecovery struct {
	// Strategy is the action to take. The empty value means GapFail.
	Strategy GapStrategy
	// MaxRecoveries bounds how many times the stream may skip ahead. Zero
	// means no bound.
	MaxRecoveries int
	// OnGap, when set, is called for every gap, including the one that stops
	// the stream, so an operator can see what happened.
	OnGap func(GapEvent)
	// Archive is the history archive provider used by GapArchive. It is
	// required for that strategy and ignored by the others.
	Archive *ArchiveGapRecoveryProvider
	// EmitArchive delivers records backfilled from the archive before the
	// source is repositioned. Without it the records are fetched but not
	// delivered, which is only useful for tests.
	EmitArchive func([]Record) error

	recovered  int
	backfilled int
}

// Recovered reports how many gaps have been recovered so far.
func (r *GapRecovery) Recovered() int { return r.recovered }

// Backfilled reports how many archive records have been recovered so far.
func (r *GapRecovery) Backfilled() int { return r.backfilled }

// Handle applies the configured strategy. It returns true when src has been
// repositioned and the caller should fetch again with an empty cursor.
func (r *GapRecovery) Handle(src Source, gap *GapError) (bool, error) {
	return r.HandleContext(context.Background(), src, gap)
}

// HandleContext is Handle with a context that bounds archive downloads.
func (r *GapRecovery) HandleContext(ctx context.Context, src Source, gap *GapError) (bool, error) {
	strategy, err := ParseGapStrategy(string(r.Strategy))
	if err != nil {
		return false, err
	}
	r.Strategy = strategy

	if strategy == GapFail {
		r.notify(GapEvent{Gap: gap, Strategy: strategy})
		return false, gap
	}

	if gap.Oldest == 0 {
		r.notify(GapEvent{Gap: gap, Strategy: strategy})
		return false, fmt.Errorf("cannot recover from a gap without a retention floor: %w", gap)
	}
	if r.MaxRecoveries > 0 && r.recovered >= r.MaxRecoveries {
		r.notify(GapEvent{Gap: gap, Strategy: strategy})
		return false, fmt.Errorf(
			"giving up after %d gap recoveries: %w", r.recovered, gap)
	}

	rewinder, ok := src.(Rewinder)
	if !ok {
		r.notify(GapEvent{Gap: gap, Strategy: strategy})
		return false, fmt.Errorf(
			"source %q cannot resume after a gap because it does not implement Rewinder: %w",
			src.Name(), gap)
	}

	backfilled := 0
	if strategy == GapArchive {
		if r.Archive == nil {
			r.notify(GapEvent{Gap: gap, Strategy: strategy})
			return false, fmt.Errorf("archive gap recovery requires an archive provider: %w", gap)
		}
		if ctx == nil {
			ctx = context.Background()
		}
		records, err := r.Archive.Recover(ctx, gap)
		if err != nil {
			r.notify(GapEvent{Gap: gap, Strategy: strategy})
			return false, fmt.Errorf("backfilling %w from the archive: %w", gap, err)
		}
		if r.EmitArchive != nil {
			if err := r.EmitArchive(records); err != nil {
				r.notify(GapEvent{Gap: gap, Strategy: strategy})
				return false, fmt.Errorf("emitting archived records for %w: %w", gap, err)
			}
		}
		backfilled = len(records)
		r.backfilled += backfilled
	}

	rewinder.Rewind(gap.Oldest)
	r.recovered++
	r.notify(GapEvent{Gap: gap, Strategy: strategy, Recovered: true, Backfilled: backfilled})
	return true, nil
}

func (r *GapRecovery) notify(event GapEvent) {
	if r.OnGap != nil {
		r.OnGap(event)
	}
}
