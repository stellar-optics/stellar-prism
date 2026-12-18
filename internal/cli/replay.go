package cli

import (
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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"github.com/stellar/go-stellar-sdk/xdr"

	lensformat "github.com/stellar-optics/stellar-xdr-lens/pkg/lens/format"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// replayFlags holds options specific to the `prism replay` command.
type replayFlags struct {
	archiveURL  string
	startLedger uint32
	endLedger   uint32
	concurrency int
	asJSON      bool
	raw         bool
	sinks       sinkFlags
}

// newReplayCmd builds the `prism replay` command.
func newReplayCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var rf replayFlags

	cmd := &cobra.Command{
		Use:   "replay --archive-url <url> --start-ledger <N> --end-ledger <M> [sink_flags]",
		Short: "Stream historical ledgers and transactions from Stellar history archives",
		Long: `Download and parse a Stellar history archive directly, offline, without
contacting live RPC nodes.

History archives do not contain ledger close metadata. Each checkpoint's
ledger-*.xdr.gz (LedgerHeaderHistoryEntry), transactions-*.xdr.gz
(TransactionHistoryEntry) and results-*.xdr.gz
(TransactionHistoryResultEntry) files are decoded as the types they
actually contain and emitted as ledger and transaction records. For
ledger close metadata (events, Soroban meta), use a SEP-54 datastore
instead: prism events --datastore-url ...

Historical records can be streamed to stdout or fanned out into any configured sink
(Parquet, ClickHouse, PostgreSQL, Kafka, etc.).`,
		Example: `  # Replay a range of ledgers to stdout as JSON
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 1000 --end-ledger 2000 --json

  # Replay into partitioned Parquet files offline
  prism replay --archive-url file:///data/stellar-archive \
    --start-ledger 50000 --end-ledger 60000 --sink-parquet-dir ./parquet_history

  # Replay directly into ClickHouse
  prism replay --archive-url https://history.stellar.org/prd/core-live/core_live_001 \
    --start-ledger 100000 --end-ledger 200000 --clickhouse-addr 127.0.0.1:9000`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := rf.validate(cmd); err != nil {
				return err
			}
			return runReplay(cmd.Context(), g, &rf, stdout, stderr)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&rf.archiveURL, "archive-url", "", "base URL or filesystem path of Stellar history archive")
	flags.Uint32Var(&rf.startLedger, "start-ledger", 0, "start ledger sequence (inclusive)")
	flags.Uint32Var(&rf.endLedger, "end-ledger", 0, "end ledger sequence (inclusive)")
	flags.IntVar(&rf.concurrency, "concurrency", 4, "concurrent download workers")
	flags.BoolVar(&rf.asJSON, "json", false, "emit NDJSON, one record per line")
	flags.BoolVar(&rf.raw, "raw", false, "leave XDR base64-encoded instead of decoding it")

	rf.sinks.register(cmd)
	return cmd
}

// NewReplayCmd returns the replay command for external callers.
func NewReplayCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	return newReplayCmd(g, stdout, stderr)
}

func (rf *replayFlags) validate(cmd *cobra.Command) error {
	if strings.TrimSpace(rf.archiveURL) == "" {
		return fmt.Errorf("--archive-url is required")
	}
	if rf.startLedger == 0 {
		return fmt.Errorf("--start-ledger must be greater than 0")
	}
	if rf.endLedger == 0 {
		return fmt.Errorf("--end-ledger must be greater than 0")
	}
	if rf.endLedger < rf.startLedger {
		return fmt.Errorf("--end-ledger (%d) cannot be less than --start-ledger (%d)", rf.endLedger, rf.startLedger)
	}
	if rf.concurrency <= 0 {
		rf.concurrency = 1
	}
	return rf.sinks.validate(cmd)
}

// runReplay coordinates concurrent archive file downloading, decompression,
// parsing, and feeding historical records into configured sinks in sequential order.
func runReplay(ctx context.Context, g *globalFlags, rf *replayFlags, stdout, stderr io.Writer) error {
	colorMode := "auto"
	if g != nil && g.color != "" {
		colorMode = g.color
	}

	var baseSink stream.Sink
	if rf.asJSON {
		baseSink = sink.NewNDJSON(stdout, !rf.raw)
	} else {
		baseSink = sink.NewHuman(stdout, lensformat.PaletteFor(stdout, colorMode), rf.raw)
	}

	outSink, err := rf.sinks.addTo(baseSink, !rf.raw, func(e error) {
		fmt.Fprintf(stderr, "prism replay: sink async error: %v\n", e)
	})
	if err != nil {
		return err
	}
	defer func() {
		if closer, ok := outSink.(io.Closer); ok {
			_ = closer.Close()
		}
	}()

	// Calculate 64-ledger checkpoints covering [startLedger, endLedger].
	// In Stellar history archives, checkpoint ledger is (seq | 0x3f).
	startChk := rf.startLedger | 0x3f
	endChk := rf.endLedger | 0x3f

	var checkpoints []uint32
	for chk := startChk; chk <= endChk; chk += 64 {
		checkpoints = append(checkpoints, chk)
	}

	type checkpointResult struct {
		checkpoint uint32
		records    []stream.Record
		err        error
	}

	resultsChan := make(chan checkpointResult, len(checkpoints))
	sem := make(chan struct{}, rf.concurrency)
	var wg sync.WaitGroup

	httpClient := &http.Client{Timeout: 30 * time.Second}

	for _, chk := range checkpoints {
		wg.Add(1)
		go func(chkSeq uint32) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				resultsChan <- checkpointResult{checkpoint: chkSeq, err: ctx.Err()}
				return
			}

			records, err := fetchAndParseCheckpoint(ctx, httpClient, rf.archiveURL, chkSeq, rf.startLedger, rf.endLedger)
			resultsChan <- checkpointResult{checkpoint: chkSeq, records: records, err: err}
		}(chk)
	}

	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	// Emit checkpoints in order as they become ready, freeing each one
	// after emission so peak memory is one checkpoint, not the range.
	pending := make(map[uint32]checkpointResult)
	next := 0
	for res := range resultsChan {
		if res.err != nil {
			return fmt.Errorf("archive checkpoint 0x%08x: %w", res.checkpoint, res.err)
		}
		pending[res.checkpoint] = res
		for next < len(checkpoints) {
			ready, ok := pending[checkpoints[next]]
			if !ok {
				break
			}
			delete(pending, checkpoints[next])
			next++
			for _, record := range ready.records {
				if err := outSink.Emit(record); err != nil {
					return fmt.Errorf("emitting ledger %d to sink: %w", record.Sequence, err)
				}
			}
		}
	}

	if err := outSink.Flush(); err != nil {
		return fmt.Errorf("flushing sink: %w", err)
	}
	return nil
}

// checkpointFile is one file of a history-archive checkpoint and the XDR
// type it actually contains.
type checkpointFile struct {
	kind string // "ledger", "transactions" or "results"
	rel  string
}

func checkpointFiles(chk uint32) []checkpointFile {
	dir := fmt.Sprintf("%02x/%02x/%02x", uint8(chk>>24), uint8(chk>>16), uint8(chk>>8))
	return []checkpointFile{
		{kind: "ledger", rel: fmt.Sprintf("ledger/%s/ledger-%08x.xdr.gz", dir, chk)},
		{kind: "transactions", rel: fmt.Sprintf("transactions/%s/transactions-%08x.xdr.gz", dir, chk)},
		{kind: "results", rel: fmt.Sprintf("results/%s/results-%08x.xdr.gz", dir, chk)},
	}
}

// fetchAndParseCheckpoint downloads one checkpoint's three files and
// converts them to ledger and transaction records within [start, end].
// Each response body is closed inside its own iteration, and each file is
// stream-decoded entry by entry, so memory stays bounded by one
// checkpoint's records rather than the decompressed archive.
func fetchAndParseCheckpoint(ctx context.Context, client *http.Client, baseURL string, chk, start, end uint32) ([]stream.Record, error) {
	var headers []xdr.LedgerHeaderHistoryEntry
	var txEntries []xdr.TransactionHistoryEntry
	var resultEntries []xdr.TransactionHistoryResultEntry

	for _, file := range checkpointFiles(chk) {
		err := func() error {
			r, err := openArchiveResource(ctx, client, baseURL, file.rel)
			if err != nil {
				return err
			}
			defer func() { _ = r.Close() }()

			switch file.kind {
			case "ledger":
				return decodeArchiveStream(r, file.rel, "LedgerHeaderHistoryEntry",
					func() xdr.DecoderFrom { return &xdr.LedgerHeaderHistoryEntry{} },
					func(entry xdr.DecoderFrom) {
						if e, ok := entry.(*xdr.LedgerHeaderHistoryEntry); ok {
							headers = append(headers, *e)
						}
					})
			case "transactions":
				return decodeArchiveStream(r, file.rel, "TransactionHistoryEntry",
					func() xdr.DecoderFrom { return &xdr.TransactionHistoryEntry{} },
					func(entry xdr.DecoderFrom) {
						if e, ok := entry.(*xdr.TransactionHistoryEntry); ok {
							txEntries = append(txEntries, *e)
						}
					})
			default:
				return decodeArchiveStream(r, file.rel, "TransactionHistoryResultEntry",
					func() xdr.DecoderFrom { return &xdr.TransactionHistoryResultEntry{} },
					func(entry xdr.DecoderFrom) {
						if e, ok := entry.(*xdr.TransactionHistoryResultEntry); ok {
							resultEntries = append(resultEntries, *e)
						}
					})
			}
		}()
		if err != nil {
			return nil, err
		}
	}

	return checkpointRecords(headers, txEntries, resultEntries, start, end)
}

// decodeArchiveStream stream-decodes a gzip-framed XDR file entry by
// entry. A file that does not decode as the expected type is rejected
// with an error naming the file and the type.
func decodeArchiveStream(r io.Reader, rel, typeName string, newEntry func() xdr.DecoderFrom, collect func(xdr.DecoderFrom)) error {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("%s: decompressing gzip: %w", rel, err)
	}
	defer func() { _ = gz.Close() }()

	streamReader := xdr.NewStream(io.NopCloser(gz))
	for {
		entry := newEntry()
		err := streamReader.ReadOne(entry)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s: decoding as %s: %w", rel, typeName, err)
		}
		collect(entry)
	}
}

// checkpointRecords converts decoded checkpoint entries to records:
// one ledger record per header and one transaction record per envelope,
// with results joined by ledger and index.
func checkpointRecords(headers []xdr.LedgerHeaderHistoryEntry, txEntries []xdr.TransactionHistoryEntry,
	resultEntries []xdr.TransactionHistoryResultEntry, start, end uint32) ([]stream.Record, error) {
	closeTimes := make(map[uint32]time.Time, len(headers))
	var records []stream.Record
	for _, header := range headers {
		seq := uint32(header.Header.LedgerSeq)
		closeTime := time.Unix(int64(header.Header.ScpValue.CloseTime), 0).UTC()
		closeTimes[seq] = closeTime
		if seq < start || seq > end {
			continue
		}
		headerXDR, err := xdr.MarshalBase64(header)
		if err != nil {
			return nil, fmt.Errorf("marshaling header XDR for ledger %d: %w", seq, err)
		}
		records = append(records, stream.Record{
			ID:       fmt.Sprintf("%010d", seq),
			Sequence: seq,
			Time:     closeTime,
			Kind:     stream.KindLedger,
			Close: &stream.LedgerClose{
				Hash:      hex.EncodeToString(header.Hash[:]),
				HeaderXDR: headerXDR,
				// History archives carry no LedgerCloseMeta, so
				// MetadataXDR stays empty rather than pretending.
			},
		})
	}

	results := make(map[uint32][]xdr.TransactionResultPair, len(resultEntries))
	for _, entry := range resultEntries {
		results[uint32(entry.LedgerSeq)] = entry.TxResultSet.Results
	}

	for _, entry := range txEntries {
		seq := uint32(entry.LedgerSeq)
		if seq < start || seq > end {
			continue
		}
		for i, envelope := range entry.TxSet.Txs {
			tx := &stream.Transaction{Index: uint32(i)} //nolint:gosec // index within one ledger
			if encoded, err := xdr.MarshalBase64(envelope); err == nil {
				tx.EnvelopeXDR = encoded
			}
			if ledgerResults := results[seq]; i < len(ledgerResults) {
				pair := ledgerResults[i]
				tx.Hash = hex.EncodeToString(pair.TransactionHash[:])
				tx.Successful = pair.Result.Result.Code == xdr.TransactionResultCodeTxSuccess
				if encoded, err := xdr.MarshalBase64(pair.Result); err == nil {
					tx.ResultXDR = encoded
				}
			}
			records = append(records, stream.Record{
				ID:          fmt.Sprintf("%010d-%07d", seq, i),
				Sequence:    seq,
				Time:        closeTimes[seq],
				Kind:        stream.KindTransaction,
				Transaction: tx,
			})
		}
	}

	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records, nil
}

func openArchiveResource(ctx context.Context, client *http.Client, baseURL, relPath string) (io.ReadCloser, error) {
	if strings.HasPrefix(baseURL, "http://") || strings.HasPrefix(baseURL, "https://") {
		targetURL := strings.TrimRight(baseURL, "/") + "/" + relPath
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("%s: HTTP %d: %s", relPath, resp.StatusCode, resp.Status)
		}
		return resp.Body, nil
	}

	localDir := baseURL
	if strings.HasPrefix(localDir, "file://") {
		if u, err := url.Parse(localDir); err == nil {
			localDir = u.Path
		} else {
			localDir = strings.TrimPrefix(localDir, "file://")
		}
	}

	fullPath := filepath.Join(localDir, relPath)
	f, err := os.Open(fullPath)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", relPath, err)
	}
	return f, nil
}
