package sink

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// ParquetSink stores the stable record envelope in UTC date partitions, one
// directory per day (dt=YYYY-MM-DD) and five columns per row: id, kind,
// ledger, time and payload (the record's JSON envelope).
//
// Rows are staged in memory and written as a new part file
// (records-000001.parquet, records-000002.parquet, ...) on Flush, on Close,
// when the UTC day changes and every DefaultParquetBatchSize rows. Each part
// is written under a temporary name and then renamed, so every file in a
// partition is a complete, readable Parquet file as soon as it appears, and
// a restarted sink continues the numbering after the parts already there. It
// never truncates or overwrites existing output (#538); a records.parquet
// left by an earlier version is not touched.
//
// Deprecated: ParquetSink is not used by the CLI and will be removed in a
// future minor release. Use NewParquet, which the CLI uses: it adds timed
// flushes and size-based rotation, and its schema is documented in
// docs/sinks/parquet_and_cloud_storage.md.
type ParquetSink struct {
	dir          string
	compression  string
	rowGroupSize int64
	batchSize    int

	mu     sync.Mutex
	day    string
	staged []parquetSinkRow
	closed bool
}

type parquetSinkRow struct {
	ID      string `parquet:"id"`
	Kind    string `parquet:"kind"`
	Ledger  uint32 `parquet:"ledger"`
	Time    int64  `parquet:"time"`
	Payload string `parquet:"payload"`
}

// parquetSinkPrefix names ParquetSink's part files inside a dt= partition.
const parquetSinkPrefix = "records"

// ParquetSinkOption configures a ParquetSink.
//
// Deprecated: see ParquetSink.
type ParquetSinkOption func(*ParquetSink)

// WithParquetSinkCompression sets the Parquet compression codec.
//
// Deprecated: see ParquetSink; use ParquetConfig.Compression with NewParquet.
func WithParquetSinkCompression(codec string) ParquetSinkOption {
	return func(s *ParquetSink) { s.compression = codec }
}

// WithParquetSinkRowGroupSize sets the row group size in bytes.
//
// Deprecated: see ParquetSink; use ParquetConfig.RowGroupSize with NewParquet.
func WithParquetSinkRowGroupSize(size int64) ParquetSinkOption {
	return func(s *ParquetSink) { s.rowGroupSize = size }
}

// NewParquetSink returns a ParquetSink writing date partitions under dir.
//
// Deprecated: see ParquetSink; use NewParquet.
func NewParquetSink(dir string, opts ...ParquetSinkOption) (*ParquetSink, error) {
	if dir == "" {
		return nil, fmt.Errorf("parquet: directory is required")
	}
	s := &ParquetSink{
		dir:          dir,
		compression:  DefaultParquetCompression,
		rowGroupSize: DefaultParquetRowGroupSize,
		batchSize:    DefaultParquetBatchSize,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// Emit stages the record for its UTC day's partition. A record with no time
// goes into today's partition.
func (s *ParquetSink) Emit(r stream.Record) error {
	b, err := MarshalRecord(r, false)
	if err != nil {
		return err
	}
	day := r.Time.UTC().Format("2006-01-02")
	if day == "0001-01-01" {
		day = time.Now().UTC().Format("2006-01-02")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrParquetClosed
	}
	if day != s.day {
		if err := s.flushLocked(); err != nil {
			return err
		}
		s.day = day
	}
	s.staged = append(s.staged, parquetSinkRow{r.ID, string(r.Kind), r.Sequence, r.Time.UnixMilli(), string(b)})
	if len(s.staged) >= s.batchSize {
		return s.flushLocked()
	}
	return nil
}

// Flush writes the staged rows as a new, complete part file.
func (s *ParquetSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

// Close writes any staged rows and closes the sink. It is safe to call more
// than once. If the final write fails, the rows stay staged and the sink stays
// open, so Close can be retried.
func (s *ParquetSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if err := s.flushLocked(); err != nil {
		return err
	}
	s.closed = true
	return nil
}

// flushLocked writes the staged rows, in arrival order, to the next free part
// file of the current day's partition. The caller must hold s.mu.
func (s *ParquetSink) flushLocked() error {
	if len(s.staged) == 0 {
		return nil
	}
	dir := filepath.Join(s.dir, "dt="+s.day)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	path, err := nextFreePart(dir, parquetSinkPrefix)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := writeParquetPart(tmp, s.staged, s.compression, s.rowGroupSize); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("parquet: writing %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("parquet: finalising %s: %w", path, err)
	}
	s.staged = s.staged[:0]
	return nil
}

// nextFreePart returns the first unused <prefix>-NNNNNN.parquet name in dir
// after the highest part already present.
func nextFreePart(dir, prefix string) (string, error) {
	for seq := highestPart(dir, prefix) + 1; ; seq++ {
		path := filepath.Join(dir, fmt.Sprintf("%s-%06d.parquet", prefix, seq))
		_, err := os.Stat(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return path, nil
		case err != nil:
			return "", fmt.Errorf("parquet: checking %s: %w", path, err)
		}
	}
}

// Defaults for the Parquet sink.
const (
	// DefaultParquetBatchSize is the number of rows per part file. Large
	// enough that files are worth reading, small enough that a live stream
	// still produces parts as it goes.
	DefaultParquetBatchSize = 5000
	// DefaultParquetFlushInterval bounds how long a partial part waits.
	DefaultParquetFlushInterval = 5 * time.Second
	// DefaultParquetFlushTimeout bounds a single COPY.
	DefaultParquetFlushTimeout = 30 * time.Second
	// DefaultParquetPrefix is the part file name prefix.
	DefaultParquetPrefix = "part"
	// DefaultParquetCompression is the Parquet compression codec.
	DefaultParquetCompression = "snappy"
	// DefaultParquetRowGroupSize is the row group size in bytes (128MB).
	DefaultParquetRowGroupSize int64 = 128 * 1024 * 1024
)

// ErrParquetClosed is returned by Emit once the sink has been closed.
var ErrParquetClosed = errors.New("parquet: sink is closed")

// parquetCompressions is the allow-list of codecs. The codec is interpolated
// into SQL, so it is validated rather than passed through.
var parquetCompressions = map[string]bool{
	"zstd":         true,
	"snappy":       true,
	"gzip":         true,
	"uncompressed": true,
}

// ParquetConfig configures a Parquet sink. The zero value is usable provided
// Dir is set.
type ParquetConfig struct {
	// Dir is the directory part files are written into. It is created if it
	// does not exist.
	Dir string
	// Prefix is the part file name prefix; files are named
	// <prefix>-000001.parquet. Existing files are never overwritten.
	Prefix string
	// BatchSize is how many rows make up one part file.
	BatchSize int
	// FlushInterval bounds how long a partial part waits before a background
	// flush.
	FlushInterval time.Duration
	// FlushTimeout bounds a single COPY.
	FlushTimeout time.Duration
	// Compression is the Parquet codec: zstd, snappy, gzip or uncompressed.
	Compression string
	// RowGroupSize controls the row group buffer size before writing columnar chunks.
	RowGroupSize int64
	// MaxFileBytes rotates the current part early once the staged rows reach
	// this many bytes, so a part is bounded by size as well as row count.
	// Zero disables size rotation and leaves parts bounded by BatchSize only.
	MaxFileBytes int64
}

func (c ParquetConfig) withDefaults() ParquetConfig {
	if c.Prefix == "" {
		c.Prefix = DefaultParquetPrefix
	}
	if c.BatchSize == 0 {
		c.BatchSize = DefaultParquetBatchSize
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = DefaultParquetFlushInterval
	}
	if c.FlushTimeout <= 0 {
		c.FlushTimeout = DefaultParquetFlushTimeout
	}
	if c.Compression == "" {
		c.Compression = DefaultParquetCompression
	}
	if c.RowGroupSize <= 0 {
		c.RowGroupSize = DefaultParquetRowGroupSize
	}
	return c
}

func (c ParquetConfig) validate() error {
	if strings.TrimSpace(c.Dir) == "" {
		return fmt.Errorf("parquet: an output directory is required")
	}
	if c.Prefix != filepath.Base(c.Prefix) || c.Prefix == "." || c.Prefix == ".." {
		return fmt.Errorf("parquet: prefix %q must be a plain file name", c.Prefix)
	}
	if c.BatchSize < 0 {
		return fmt.Errorf("parquet: batch size must not be negative, got %d", c.BatchSize)
	}
	if c.RowGroupSize < 0 {
		return fmt.Errorf("parquet: row group size must not be negative, got %d", c.RowGroupSize)
	}
	if c.MaxFileBytes < 0 {
		return fmt.Errorf("parquet: max file size must not be negative, got %d", c.MaxFileBytes)
	}
	if !parquetCompressions[strings.ToLower(c.Compression)] {
		return fmt.Errorf(
			"parquet: unknown compression %q; expected one of zstd, snappy, gzip, uncompressed",
			c.Compression)
	}
	return nil
}

// Parquet writes records as columnar Parquet part files using a pure-Go
// encoder (parquet-go).
//
// Rows are staged in an in-memory buffer and flushed as sorted Parquet part
// files. Each flush becomes one part file, so memory stays bounded even on a
// long backfill and a matching glob (`*.parquet`) reads the whole stream back.
// Part files are written to a temporary name and renamed, so an interrupted
// flush cannot leave a truncated part behind.
//
// A background goroutine performs the timed flushes; Close stops it and waits
// for it to finish.
type Parquet struct {
	cfg ParquetConfig

	mu           sync.Mutex
	staged       []parquetRecordRow
	pendingBytes int64
	pendingErr   error
	closed       bool
	partSeq      int
	parts        int
	written      int64

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// parquetRecordRow is the columnar schema for part files written by Parquet.
type parquetRecordRow struct {
	ID            string     `parquet:"id"`
	Ledger        uint64     `parquet:"ledger"`
	Kind          string     `parquet:"kind"`
	ClosedAt      *time.Time `parquet:"closed_at,optional,timestamp(microsecond)"`
	Hash          *string    `parquet:"hash,optional"`
	ContractID    *string    `parquet:"contract_id,optional"`
	TxHash        *string    `parquet:"tx_hash,optional"`
	TxIndex       *uint32    `parquet:"tx_index,optional"`
	OpIndex       *uint32    `parquet:"op_index,optional"`
	Successful    *bool      `parquet:"successful,optional"`
	TopicsXDR     []string   `parquet:"topics_xdr,list,optional"`
	ValueXDR      *string    `parquet:"value_xdr,optional"`
	EnvelopeXDR   *string    `parquet:"envelope_xdr,optional"`
	ResultXDR     *string    `parquet:"result_xdr,optional"`
	ResultMetaXDR *string    `parquet:"result_meta_xdr,optional"`
	HeaderXDR     *string    `parquet:"header_xdr,optional"`
	MetadataXDR   *string    `parquet:"metadata_xdr,optional"`
}

func parquetWriterOptions(compression string, rowGroupSize int64) []parquet.WriterOption {
	var writerOpts []parquet.WriterOption
	switch strings.ToLower(compression) {
	case "snappy":
		writerOpts = append(writerOpts, parquet.Compression(&parquet.Snappy))
	case "zstd":
		writerOpts = append(writerOpts, parquet.Compression(&parquet.Zstd))
	case "gzip":
		writerOpts = append(writerOpts, parquet.Compression(&parquet.Gzip))
	case "uncompressed":
		writerOpts = append(writerOpts, parquet.Compression(&parquet.Uncompressed))
	}
	if rowGroupSize > 0 {
		writerOpts = append(writerOpts, parquet.WriteBufferSize(int(rowGroupSize)))
	}
	return writerOpts
}

// NewParquet starts a Parquet sink writing part files into cfg.Dir.
func NewParquet(ctx context.Context, cfg ParquetConfig) (*Parquet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("parquet: resolving %s: %w", cfg.Dir, err)
	}
	cfg.Dir = dir
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("parquet: creating %s: %w", dir, err)
	}

	t := &Parquet{
		cfg:  cfg,
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
	t.partSeq = highestPart(t.cfg.Dir, t.cfg.Prefix)
	go t.run()
	return t, nil
}

// Emit implements stream.Sink by staging the row in memory and writing a part
// file once the batch fills.
func (t *Parquet) Emit(r stream.Record) error {
	row, err := parquetRow(r)
	if err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return ErrParquetClosed
	}
	if t.pendingErr != nil {
		err := t.pendingErr
		t.pendingErr = nil
		return err
	}

	t.staged = append(t.staged, row)
	t.pendingBytes += estimateParquetRowBytes(row)
	if len(t.staged) < t.cfg.BatchSize &&
		(t.cfg.MaxFileBytes <= 0 || t.pendingBytes < t.cfg.MaxFileBytes) {
		return nil
	}
	return t.flushLocked(context.Background())
}

// Flush implements stream.Sink by writing any staged rows as a part file now.
func (t *Parquet) Flush() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil
	}
	err := t.flushLocked(context.Background())
	if err == nil {
		t.pendingErr = nil
	}
	return err
}

// Close writes the final part and stops the background flusher. It is safe to
// call more than once, and always waits for the goroutine it starts.
func (t *Parquet) Close() error {
	t.closeOnce.Do(func() {
		close(t.stop)
		<-t.done

		t.mu.Lock()
		t.closed = true
		err := t.flushLocked(context.Background())
		t.mu.Unlock()

		t.closeErr = err
	})
	return t.closeErr
}

// Parts reports how many part files have been written.
func (t *Parquet) Parts() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.parts
}

// Written reports how many rows have been written to part files.
func (t *Parquet) Written() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.written
}

// run performs the periodic flush, and exits as soon as Close signals it.
func (t *Parquet) run() {
	defer close(t.done)

	ticker := time.NewTicker(t.cfg.FlushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-t.stop:
			return
		case <-ticker.C:
			t.mu.Lock()
			if err := t.flushLocked(context.Background()); err != nil && t.pendingErr == nil {
				t.pendingErr = err
			}
			t.mu.Unlock()
		}
	}
}

// flushLocked writes the staged rows into a new part file, sorted by id so
// output is deterministic. The caller must hold t.mu.
func (t *Parquet) flushLocked(ctx context.Context) error {
	if len(t.staged) == 0 {
		return nil
	}

	path, err := t.nextPartPath()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, t.cfg.FlushTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("parquet: writing %s: %w", path, err)
	}

	rows := make([]parquetRecordRow, len(t.staged))
	copy(rows, t.staged)
	slices.SortFunc(rows, func(a, b parquetRecordRow) int {
		return cmp.Compare(a.ID, b.ID)
	})

	tmp := path + ".tmp"
	if err := writeParquetPart(tmp, rows, t.cfg.Compression, t.cfg.RowGroupSize); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("parquet: writing %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("parquet: finalising %s: %w", path, err)
	}

	t.staged = t.staged[:0]
	t.pendingBytes = 0
	t.parts++
	t.written += int64(len(rows))
	return nil
}

func writeParquetPart[T any](path string, rows []T, compression string, rowGroupSize int64) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	w := parquet.NewGenericWriter[T](f, parquetWriterOptions(compression, rowGroupSize)...)
	if _, err := w.Write(rows); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// estimateParquetRowBytes approximates the uncompressed size of one staged
// row. It only drives size-based rotation, so an estimate is enough: strings
// dominate, and fixed-width columns contribute their width.
func estimateParquetRowBytes(row parquetRecordRow) int64 {
	size := int64(len(row.ID) + len(row.Kind) + 64)
	addPtr := func(s *string) {
		if s != nil {
			size += int64(len(*s))
		}
	}
	addPtr(row.Hash)
	addPtr(row.ContractID)
	addPtr(row.TxHash)
	addPtr(row.ValueXDR)
	addPtr(row.EnvelopeXDR)
	addPtr(row.ResultXDR)
	addPtr(row.ResultMetaXDR)
	addPtr(row.HeaderXDR)
	addPtr(row.MetadataXDR)
	for _, s := range row.TopicsXDR {
		size += int64(len(s))
	}
	return size
}

// nextPartPath picks the next free part file name, continuing after any files
// a previous run left in the directory.
func (t *Parquet) nextPartPath() (string, error) {
	for {
		t.partSeq++
		name := fmt.Sprintf("%s-%06d.parquet", t.cfg.Prefix, t.partSeq)
		path := filepath.Join(t.cfg.Dir, name)
		_, err := os.Stat(path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return path, nil
		case err != nil:
			return "", fmt.Errorf("parquet: checking %s: %w", path, err)
		}
	}
}

// highestPart returns the highest part number already present in dir, so a
// restarted run appends rather than overwriting.
func highestPart(dir, prefix string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	highest := 0
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, prefix+"-") || !strings.HasSuffix(name, ".parquet") {
			continue
		}
		var n int
		if _, err := fmt.Sscanf(strings.TrimSuffix(strings.TrimPrefix(name, prefix+"-"), ".parquet"), "%d", &n); err != nil {
			continue
		}
		if n > highest {
			highest = n
		}
	}
	return highest
}

func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// parquetRow flattens a record into the Parquet part file schema.
//
// Absent fields are left nil so Parquet stores NULL, not a zero value.
// A zero time.Time would otherwise be stored as year 1 rather than NULL.
func parquetRow(r stream.Record) (parquetRecordRow, error) {
	row := parquetRecordRow{
		ID:     r.ID,
		Ledger: uint64(r.Sequence),
		Kind:   string(r.Kind),
	}
	if !r.Time.IsZero() {
		ts := r.Time.UTC()
		row.ClosedAt = &ts
	}

	switch r.Kind {
	case stream.KindEvent:
		e := r.Event
		if e == nil {
			return parquetRecordRow{}, fmt.Errorf("parquet: event record %s has no payload", r.ID)
		}
		row.ContractID = optionalString(e.ContractID)
		row.TxHash = optionalString(e.TxHash)
		txIdx := e.TxIndex
		opIdx := e.OpIndex
		row.TxIndex = &txIdx
		row.OpIndex = &opIdx
		if len(e.TopicXDR) > 0 {
			topics := make([]string, len(e.TopicXDR))
			copy(topics, e.TopicXDR)
			row.TopicsXDR = topics
		}
		row.ValueXDR = optionalString(e.ValueXDR)

	case stream.KindLedger:
		c := r.Close
		if c == nil {
			return parquetRecordRow{}, fmt.Errorf("parquet: ledger record %s has no payload", r.ID)
		}
		row.Hash = optionalString(c.Hash)
		row.HeaderXDR = optionalString(c.HeaderXDR)
		row.MetadataXDR = optionalString(c.MetadataXDR)

	case stream.KindTransaction:
		tx := r.Transaction
		if tx == nil {
			return parquetRecordRow{}, fmt.Errorf("parquet: transaction record %s has no payload", r.ID)
		}
		row.TxHash = optionalString(tx.Hash)
		txIdx := tx.Index
		ok := tx.Successful
		row.TxIndex = &txIdx
		row.Successful = &ok
		row.EnvelopeXDR = optionalString(tx.EnvelopeXDR)
		row.ResultXDR = optionalString(tx.ResultXDR)
		row.ResultMetaXDR = optionalString(tx.ResultMetaXDR)

	default:
		return parquetRecordRow{}, fmt.Errorf("parquet: unknown record kind %q", r.Kind)
	}

	return row, nil
}
