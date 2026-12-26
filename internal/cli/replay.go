package cli

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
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
		Short: "Stream historical ledgers from Stellar history archive buckets",
		Long: `Download and parse historical ledger close metadata directly from Stellar
history archive buckets (GZ/XDR files) offline, without contacting live RPC nodes.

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
		metas      []xdr.LedgerCloseMeta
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

			metas, err := fetchAndParseCheckpoint(ctx, httpClient, rf.archiveURL, chkSeq, rf.startLedger, rf.endLedger)
			resultsChan <- checkpointResult{checkpoint: chkSeq, metas: metas, err: err}
		}(chk)
	}

	// Close results channel once all workers finish
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	byCheckpoint := make(map[uint32][]xdr.LedgerCloseMeta)
	for res := range resultsChan {
		if res.err != nil {
			return fmt.Errorf("archive checkpoint 0x%08x: %w", res.checkpoint, res.err)
		}
		byCheckpoint[res.checkpoint] = res.metas
	}

	// Flatten and sort ledgers to ensure strictly sequential ingestion
	var allMetas []xdr.LedgerCloseMeta
	for _, chk := range checkpoints {
		metas := byCheckpoint[chk]
		for _, m := range metas {
			seq := m.LedgerSequence()
			if seq >= rf.startLedger && seq <= rf.endLedger {
				allMetas = append(allMetas, m)
			}
		}
	}

	sort.Slice(allMetas, func(i, j int) bool {
		return allMetas[i].LedgerSequence() < allMetas[j].LedgerSequence()
	})

	for _, m := range allMetas {
		record, err := ledgerCloseMetaToRecord(m)
		if err != nil {
			return err
		}
		if err := outSink.Emit(record); err != nil {
			return fmt.Errorf("emitting ledger %d to sink: %w", record.Sequence, err)
		}
	}

	if err := outSink.Flush(); err != nil {
		return fmt.Errorf("flushing sink: %w", err)
	}
	return nil
}

// checkpointRelativePaths returns candidate relative archive paths for a checkpoint.
func checkpointRelativePaths(chk uint32) []string {
	dir1 := fmt.Sprintf("%02x", uint8(chk>>24))
	dir2 := fmt.Sprintf("%02x", uint8(chk>>16))
	dir3 := fmt.Sprintf("%02x", uint8(chk>>8))

	return []string{
		fmt.Sprintf("history/%s/%s/%s/history-%08x.xdr.gz", dir1, dir2, dir3, chk),
		fmt.Sprintf("ledger/%s/%s/%s/ledger-%08x.xdr.gz", dir1, dir2, dir3, chk),
		fmt.Sprintf("%s/%s/%s/history-%08x.xdr.gz", dir1, dir2, dir3, chk),
		fmt.Sprintf("history-%08x.xdr.gz", chk),
	}
}

func fetchAndParseCheckpoint(ctx context.Context, client *http.Client, baseURL string, chk, startLedger, endLedger uint32) ([]xdr.LedgerCloseMeta, error) {
	relPaths := checkpointRelativePaths(chk)
	var lastErr error

	for _, rel := range relPaths {
		r, err := openArchiveResource(ctx, client, baseURL, rel)
		if err != nil {
			lastErr = err
			continue
		}

		var metas []xdr.LedgerCloseMeta
		err = streamLedgerCloseMeta(r, rel, defaultMaxReplayRecordBytes, func(meta xdr.LedgerCloseMeta) error {
			seq := meta.LedgerSequence()
			if seq >= startLedger && seq <= endLedger {
				metas = append(metas, meta)
			}
			return nil
		})
		_ = r.Close()
		if err != nil {
			return nil, fmt.Errorf("decoding %s: %w", rel, err)
		}
		return metas, nil
	}
	return nil, fmt.Errorf("checkpoint %08x not found in archive (%w)", chk, lastErr)
}

func openArchiveResource(ctx context.Context, client *http.Client, baseURL, relPath string) (io.ReadCloser, error) {
	// Check if baseURL is an HTTP(S) URL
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
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, resp.Status)
		}
		return resp.Body, nil
	}

	// Local filesystem path (either file:// or raw path)
	localDir := baseURL
	if strings.HasPrefix(localDir, "file://") {
		u, err := url.Parse(localDir)
		if err == nil {
			localDir = u.Path
		} else {
			localDir = strings.TrimPrefix(localDir, "file://")
		}
	}

	fullPath := filepath.Join(localDir, relPath)
	return os.Open(fullPath)
}

// defaultMaxReplayRecordBytes bounds the maximum decompressed size of a single
// LedgerCloseMeta record read from a gzip archive to prevent OOM on
// decompression bombs or malformed length prefixes.
const defaultMaxReplayRecordBytes int64 = 64 << 20

func formatReplayParseError(fileLabel string, line int, err error) error {
	if fileLabel != "" {
		return fmt.Errorf("%s: line %d: %w", fileLabel, line, err)
	}
	return fmt.Errorf("line %d: %w", line, err)
}

func parseLedgerCloseMetaStream(r io.Reader) ([]xdr.LedgerCloseMeta, error) {
	var metas []xdr.LedgerCloseMeta
	if err := streamLedgerCloseMeta(r, "", defaultMaxReplayRecordBytes, func(meta xdr.LedgerCloseMeta) error {
		metas = append(metas, meta)
		return nil
	}); err != nil {
		return nil, err
	}
	return metas, nil
}

// streamLedgerCloseMeta decompresses and decodes LedgerCloseMeta records from r
// in a streaming fashion without buffering the full decompressed payload in memory.
func streamLedgerCloseMeta(r io.Reader, fileLabel string, maxRecordBytes int64, fn func(xdr.LedgerCloseMeta) error) error {
	if maxRecordBytes <= 0 {
		maxRecordBytes = defaultMaxReplayRecordBytes
	}

	gz, err := gzip.NewReader(r)
	if err != nil {
		return formatReplayParseError(fileLabel, 1, fmt.Errorf("decompressing gzip: %w", err))
	}
	defer gz.Close()

	br := bufio.NewReaderSize(gz, 64*1024)
	hdr, err := br.Peek(4)
	if errors.Is(err, io.EOF) && len(hdr) == 0 {
		return nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return formatReplayParseError(fileLabel, 1, fmt.Errorf("reading decompressed data: %w", err))
	}
	if len(hdr) < 4 {
		return formatReplayParseError(fileLabel, 1, fmt.Errorf("truncated XDR stream (%d bytes)", len(hdr)))
	}

	// Unframed LedgerCloseMeta begins with the 4-byte union discriminant V (0, 1, or 2).
	// Framed XDR records begin with an RFC 5531 record-marking header where bit 31
	// is the last-fragment flag or the fragment length is >= 4.
	firstWord := binary.BigEndian.Uint32(hdr)
	if (firstWord&0x80000000) == 0 && firstWord <= 2 {
		return streamUnframedLedgerCloseMeta(br, fileLabel, maxRecordBytes, fn)
	}
	return streamFramedLedgerCloseMeta(br, fileLabel, maxRecordBytes, fn)
}

func streamFramedLedgerCloseMeta(br *bufio.Reader, fileLabel string, maxRecordBytes int64, fn func(xdr.LedgerCloseMeta) error) error {
	var recBuf bytes.Buffer

	for line := 1; ; line++ {
		if _, err := br.Peek(1); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return formatReplayParseError(fileLabel, line, fmt.Errorf("reading framed XDR header: %w", err))
		}

		recBuf.Reset()
		if err := readFramedXDRRecord(br, maxRecordBytes, &recBuf); err != nil {
			return formatReplayParseError(fileLabel, line, err)
		}

		var meta xdr.LedgerCloseMeta
		r := bytes.NewReader(recBuf.Bytes())
		if _, err := xdr.Unmarshal(r, &meta); err != nil {
			return formatReplayParseError(fileLabel, line, fmt.Errorf("reading framed XDR: %w", err))
		}
		if r.Len() != 0 {
			return formatReplayParseError(fileLabel, line, fmt.Errorf("reading framed XDR: %d trailing bytes in record", r.Len()))
		}
		if err := fn(meta); err != nil {
			return err
		}
	}
}

func readFramedXDRRecord(r io.Reader, maxRecordBytes int64, dst *bytes.Buffer) error {
	var hdrBuf [4]byte
	var total int64

	for {
		if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return fmt.Errorf("reading framed XDR header: %w", err)
		}

		hdr := binary.BigEndian.Uint32(hdrBuf[:])
		last := (hdr & 0x80000000) != 0
		fragLen := int64(hdr & 0x7fffffff)

		if total+fragLen > maxRecordBytes {
			return fmt.Errorf("framed record size %d exceeds maximum %d bytes", total+fragLen, maxRecordBytes)
		}

		if fragLen > 0 {
			n, err := io.CopyN(dst, r, fragLen)
			total += n
			if err != nil {
				return fmt.Errorf("reading framed XDR payload: %w", err)
			}
		}

		if last {
			return nil
		}
	}
}

func streamUnframedLedgerCloseMeta(br *bufio.Reader, fileLabel string, maxRecordBytes int64, fn func(xdr.LedgerCloseMeta) error) error {
	lr := &io.LimitedReader{R: br, N: maxRecordBytes}

	for line := 1; ; line++ {
		if _, err := br.Peek(1); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return formatReplayParseError(fileLabel, line, fmt.Errorf("reading decompressed data: %w", err))
		}

		lr.N = maxRecordBytes
		var meta xdr.LedgerCloseMeta
		if _, err := xdr.Unmarshal(lr, &meta); err != nil {
			if lr.N == 0 {
				return formatReplayParseError(fileLabel, line, fmt.Errorf("record exceeds maximum size of %d bytes", maxRecordBytes))
			}
			return formatReplayParseError(fileLabel, line, fmt.Errorf("unframed XDR unmarshal: %w", err))
		}
		if err := fn(meta); err != nil {
			return err
		}
	}
}

func ledgerCloseMetaToRecord(m xdr.LedgerCloseMeta) (stream.Record, error) {
	seq := m.LedgerSequence()
	closedAt := m.ClosedAt()
	headerXDR, err := xdr.MarshalBase64(m.LedgerHeaderHistoryEntry())
	if err != nil {
		return stream.Record{}, fmt.Errorf("marshaling header XDR for ledger %d: %w", seq, err)
	}
	metaXDR, err := xdr.MarshalBase64(m)
	if err != nil {
		return stream.Record{}, fmt.Errorf("marshaling meta XDR for ledger %d: %w", seq, err)
	}
	lh := m.LedgerHash()
	hash := hex.EncodeToString(lh[:])

	return stream.Record{
		ID:       fmt.Sprintf("%010d", seq),
		Sequence: seq,
		Time:     closedAt,
		Kind:     stream.KindLedger,
		Close: &stream.LedgerClose{
			Hash:        hash,
			HeaderXDR:   headerXDR,
			MetadataXDR: metaXDR,
		},
	}, nil
}
