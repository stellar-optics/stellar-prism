package stream

import (
	"context"
	"fmt"
	"io"
	"time"
)

// Batch is one page of records returned by a Source, together with the
// server-reported bounds the state machine needs to detect a gap.
type Batch struct {
	// Records are in ascending ID order.
	Records []Record
	// NextCursor resumes the stream immediately after the last record. An
	// empty value means the Source has no further position to offer, and the
	// tailer will keep using the previous cursor.
	NextCursor string
	// Latest is the newest ledger the server has ingested.
	Latest uint32
	// LatestCloseTime is when Latest closed, when the server reports it. The
	// adaptive poller uses it to measure real ledger close intervals instead
	// of inferring them from when a poll happened to notice the head move.
	// Zero means unknown.
	LatestCloseTime time.Time
	// Oldest is the oldest ledger the server still retains. Data before this
	// point has been pruned and is unrecoverable — the only way a gap can
	// occur.
	Oldest uint32
	// Full reports that the page hit the server's limit, meaning more records
	// are already available and the tailer should fetch again without waiting.
	Full bool
}

// Source produces a stream of Records from some upstream, one page at a time.
//
// Implementations must honour three rules, which the tailer relies on for its
// delivery guarantee:
//
//  1. Records within a Batch are ordered by ascending ID.
//  2. Record.ID is fixed-width and zero-padded, so lexicographic order equals
//     chronological order across the whole stream, not just within a page.
//  3. Fetching with the same cursor twice yields the same records. The tailer
//     retries a failed fetch with the unchanged cursor, so a Source that
//     advances internal state on a failed call would create a gap.
//
// To add a new stream source, implement this interface and wire it into a
// command. Nothing in the tailer or in any Sink needs to change. See
// docs/architecture.md.
type Source interface {
	// Name identifies the source in errors and diagnostics.
	Name() string

	// Fetch returns the next page. On the first call cursor is empty, and the
	// Source starts from whatever position it was configured with.
	Fetch(ctx context.Context, cursor string) (Batch, error)

	// CursorLedger reports which ledger a cursor refers to. It returns false
	// when the cursor cannot be interpreted, in which case the tailer skips
	// gap detection for that step rather than guessing.
	CursorLedger(cursor string) (uint32, bool)
}

// Sink consumes records produced by a stream.
//
// Emit is called synchronously from the tailer's single goroutine, so a slow
// Sink applies natural backpressure to polling. That is deliberate: there is
// no internal queue to grow without bound when a downstream consumer stalls.
//
// The tailer persists the stream position as soon as Emit returns nil, so a
// nil return is the sink taking responsibility for the record. A sink that
// buffers internally should bound the buffer and block in Emit when it is
// full rather than drop records, and deliver everything it holds in Flush.
// A sink that owns connections or goroutines should also implement
// io.Closer; the CLI calls Close after the final Flush.
//
// To add a new output format, implement this interface. The step-by-step
// guide, including backpressure and concurrency rules and a complete Redis
// Streams sink, is docs/contributing/authoring_custom_sinks.md; see also
// docs/architecture.md.
type Sink interface {
	// Emit writes a single record.
	Emit(r Record) error
	// Flush releases any buffered output. It is called when the stream ends,
	// including on cancellation.
	Flush() error
}

// ContextSink is a Sink that accepts the caller's context.
//
// The tailer passes the context of the page being processed, so a sink that
// creates trace spans can nest them under the poll_page span and see where a
// record's time was actually spent. Sinks that do not implement it are still
// supported: the tailer falls back to Emit and the sink's work appears in the
// stream's own sink_write span instead.
type ContextSink interface {
	Sink
	// EmitContext writes a single record. The context carries cancellation,
	// deadlines and the active trace span.
	EmitContext(ctx context.Context, r Record) error
}

// ContextFlusher is a Sink that accepts the caller's context when flushing.
// The tailer uses it instead of Flush when available, so a cancellation or
// drain deadline reaches the sink.
type ContextFlusher interface {
	FlushContext(ctx context.Context) error
}

// ImmediateCheckpointer is implemented by unbuffered sinks whose Emit is
// already durable when it returns (for example NDJSON written to stdout and
// flushed per record). Such a sink opts out of waiting for a batch flush
// before the tailer checkpoints the position.
type ImmediateCheckpointer interface {
	ImmediateCheckpoint() bool
}

// SinkFunc adapts a plain function to the Sink interface, for tests and for
// trivial sinks with nothing to flush.
type SinkFunc func(r Record) error

// Emit implements Sink.
func (f SinkFunc) Emit(r Record) error { return f(r) }

// Flush implements Sink and does nothing.
func (f SinkFunc) Flush() error { return nil }

// WriterFlusher is the subset of bufio.Writer that sinks use, so that a sink
// can be constructed over any writer in tests.
type WriterFlusher interface {
	io.Writer
	Flush() error
}

// GapError reports that records were irrecoverably missed because the stream
// fell behind the server's retention window.
//
// This is the only way prism can lose records, and it is always reported
// rather than silently skipped: a stream with an unannounced hole is worse
// than one that stops. The CLI exits with status 2 on a GapError.
//
// It happens when a consumer is stopped, or falls behind, for longer than the
// RPC node's retention window. Diagnosis and recovery (--gap-strategy,
// re-anchoring with --from, `prism rewind`, backfilling the missed range from
// another provider) are covered step by step in
// docs/troubleshooting/streaming_gaps_and_lag.md.
type GapError struct {
	// Source names the stream that gapped.
	Source string
	// From is the ledger the stream had reached.
	From uint32
	// Oldest is the earliest ledger the server still retains.
	Oldest uint32
}

func (e *GapError) Error() string {
	return fmt.Sprintf(
		"gap in %s stream: resumed at ledger %d but the server has pruned everything before ledger %d, so ledgers %d-%d were missed",
		e.Source, e.From, e.Oldest, e.From, e.Oldest-1,
	)
}
