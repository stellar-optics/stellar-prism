package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// MultiSinkPolicy decides what MultiSink does when a child cannot take a
// record: its Emit failed, its circuit breaker is open, or (for best-effort
// and dlq) its queue is full.
type MultiSinkPolicy string

const (
	// MultiSinkFailFast stops the stream at the first failed delivery. The
	// failure is returned from the next Emit and from every Flush, so the
	// stream's cursor, which is committed only after a successful Flush, is
	// never committed past a record a child did not take. A full queue
	// applies backpressure rather than dropping anything. The default.
	MultiSinkFailFast MultiSinkPolicy = "fail-fast"
	// MultiSinkBestEffort drops a failed delivery for that child only,
	// counts it (MultiSink.Dropped) and reports it through OnError. The other
	// children and the stream carry on, and a full queue drops too, so no
	// child can hold the others back.
	MultiSinkBestEffort MultiSinkPolicy = "best-effort"
	// MultiSinkDLQ hands a failed or overflowing delivery to OnFailure, a
	// dead letter queue, so it is recorded rather than lost. Only a failure
	// to dead-letter it stops the stream, exactly as under fail-fast.
	MultiSinkDLQ MultiSinkPolicy = "dlq"

	// MultiSinkAbortAll is the earlier name of MultiSinkFailFast.
	MultiSinkAbortAll MultiSinkPolicy = "abort-all"
	// MultiSinkContinueAndDLQ is the earlier name of MultiSinkDLQ.
	MultiSinkContinueAndDLQ MultiSinkPolicy = "continue-and-dlq"
)

// DefaultMultiSinkQueue is the per-child queue used when none is set.
const DefaultMultiSinkQueue = 256

// DefaultBreakerThreshold is how many consecutive failed deliveries open a
// child's circuit breaker when none is set.
const DefaultBreakerThreshold = 5

// DefaultBreakerCooldown is how long an open breaker rejects deliveries
// before it lets one probe through, when none is set.
const DefaultBreakerCooldown = 30 * time.Second

// ErrCircuitOpen is the failure recorded for a delivery a child's circuit
// breaker rejected without calling the child.
var ErrCircuitOpen = errors.New("circuit breaker open")

// ErrMultiSinkClosed is returned by Emit once the sink has been closed.
var ErrMultiSinkClosed = errors.New("multi sink: sink is closed")

// errQueueFull is the failure recorded for a delivery that a full child
// queue could not accept under best-effort or dlq.
var errQueueFull = errors.New("queue full")

// MultiSinkOptions configures a MultiSink. The zero value is the fail-fast
// policy with the default queue and breaker.
type MultiSinkOptions struct {
	// Policy is what to do when a child cannot take a record. Empty means
	// MultiSinkFailFast.
	Policy MultiSinkPolicy
	// OnFailure dead-letters a failed delivery. Required for MultiSinkDLQ,
	// ignored otherwise. Returning an error stops the stream, exactly as a
	// fail-fast failure does. Calls are serialised, so it need not be safe
	// for concurrent use.
	OnFailure func(stream.Record, error) error
	// OnError observes failures that do not stop the stream: deliveries
	// dropped under best-effort, and circuit breaker transitions. It is
	// called from the children's goroutines and must not block.
	OnError func(error)
	// QueueSize is each child's queue capacity. Zero means
	// DefaultMultiSinkQueue.
	QueueSize int
	// BreakerThreshold is how many consecutive failed deliveries open a
	// child's breaker. Zero means DefaultBreakerThreshold; a negative value
	// disables the breaker.
	BreakerThreshold int
	// BreakerCooldown is how long an open breaker rejects deliveries before
	// it lets one probe through. Zero means DefaultBreakerCooldown.
	BreakerCooldown time.Duration
	// Names labels each child in errors and metrics, by position. A missing
	// name defaults to "sink <index>".
	Names []string
	// Meter creates the breaker-state gauge. Nil uses the global meter
	// provider, as the rest of prism's metrics do.
	Meter metric.Meter
	// Now is the clock the breakers read. Nil means time.Now; injectable for
	// tests.
	Now func() time.Time
}

// MultiSink delivers every record to several sinks, each behind its own
// bulkhead: a goroutine, a bounded queue and a circuit breaker.
//
// A slow child therefore never delays the others. Each child takes records
// from its own queue at its own pace, and a child that keeps failing has its
// breaker opened, so its deliveries are rejected at once instead of each
// waiting out a timeout. While open, the breaker lets one probe through every
// BreakerCooldown (half-open), and closes again after a successful one. Each
// child's breaker state is exported as the prism.sink.breaker.state gauge.
//
// Emit returns once the record is queued for every child. Flush waits until
// every queue has drained and every child has flushed, and reports anything
// the policy says must stop the stream. Because the stream commits its cursor
// only after a successful Flush, records a child has not taken are never
// skipped: under fail-fast a failure stops the stream and the run resumes
// from the last committed position. What happens to a failed delivery
// otherwise is the Policy: see MultiSinkFailFast, MultiSinkBestEffort and
// MultiSinkDLQ.
type MultiSink struct {
	children []*multiChild
	policy   MultiSinkPolicy
	opts     MultiSinkOptions

	// mu orders Emit, Flush and Close against each other.
	mu     sync.Mutex
	closed bool

	// failMu guards failure, the first error that must stop the stream. It
	// is sticky: once set, every later Emit and Flush returns it.
	failMu  sync.Mutex
	failure error

	// dlqMu serialises OnFailure calls from the children's goroutines.
	dlqMu sync.Mutex

	dropped    atomic.Int64
	unregister func() error
}

type multiJob struct {
	record stream.Record
	flush  bool
	ack    chan error
}

type multiChild struct {
	index   int
	name    string
	sink    stream.Sink
	jobs    chan multiJob
	done    chan struct{}
	breaker *breaker
}

// NewMultiSink starts one worker per sink. Call Close to stop them; records
// already queued are delivered first.
func NewMultiSink(sinks []stream.Sink, opts MultiSinkOptions) (*MultiSink, error) {
	policy, err := normalizeMultiSinkPolicy(opts.Policy)
	if err != nil {
		return nil, err
	}
	if policy == MultiSinkDLQ && opts.OnFailure == nil {
		return nil, errors.New("multi sink: the dlq policy needs OnFailure to dead-letter failed deliveries")
	}
	queue := opts.QueueSize
	if queue <= 0 {
		queue = DefaultMultiSinkQueue
	}
	threshold := opts.BreakerThreshold
	if threshold == 0 {
		threshold = DefaultBreakerThreshold
	}
	cooldown := opts.BreakerCooldown
	if cooldown <= 0 {
		cooldown = DefaultBreakerCooldown
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	m := &MultiSink{policy: policy, opts: opts}
	for i, s := range sinks {
		name := fmt.Sprintf("sink %d", i)
		if i < len(opts.Names) && opts.Names[i] != "" {
			name = opts.Names[i]
		}
		m.children = append(m.children, &multiChild{
			index:   i,
			name:    name,
			sink:    s,
			jobs:    make(chan multiJob, queue),
			done:    make(chan struct{}),
			breaker: &breaker{threshold: threshold, cooldown: cooldown, now: now},
		})
	}
	if err := m.registerMetrics(); err != nil {
		return nil, err
	}
	for _, c := range m.children {
		go m.run(c)
	}
	return m, nil
}

func normalizeMultiSinkPolicy(p MultiSinkPolicy) (MultiSinkPolicy, error) {
	switch p {
	case "", MultiSinkFailFast, MultiSinkAbortAll:
		return MultiSinkFailFast, nil
	case MultiSinkBestEffort:
		return MultiSinkBestEffort, nil
	case MultiSinkDLQ, MultiSinkContinueAndDLQ:
		return MultiSinkDLQ, nil
	}
	return "", fmt.Errorf("multi sink: invalid policy %q: want %q, %q or %q",
		p, MultiSinkFailFast, MultiSinkBestEffort, MultiSinkDLQ)
}

// registerMetrics exports each child's breaker state, read when the meter is
// collected, so the gauge never lags the breaker.
func (m *MultiSink) registerMetrics() error {
	meter := m.opts.Meter
	if meter == nil {
		meter = otel.GetMeterProvider().Meter(stream.TracerName)
	}
	gauge, err := meter.Int64ObservableGauge("prism.sink.breaker.state",
		metric.WithDescription("circuit breaker state of each multi sink child: 0 closed, 1 half-open, 2 open"))
	if err != nil {
		return fmt.Errorf("multi sink: creating the breaker gauge: %w", err)
	}
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, c := range m.children {
			o.ObserveInt64(gauge, int64(c.breaker.State()), metric.WithAttributes(
				attribute.String("sink", c.name),
				attribute.Int("index", c.index),
			))
		}
		return nil
	}, gauge)
	if err != nil {
		return fmt.Errorf("multi sink: registering the breaker gauge: %w", err)
	}
	m.unregister = reg.Unregister
	return nil
}

// Emit implements stream.Sink by queueing the record for every child without
// waiting for any of them to write it. Under fail-fast a full queue blocks
// until there is room; under best-effort and dlq it is a failed delivery for
// that child only.
func (m *MultiSink) Emit(r stream.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return ErrMultiSinkClosed
	}
	if err := m.fatal(); err != nil {
		return err
	}
	for _, c := range m.children {
		job := multiJob{record: r}
		select {
		case c.jobs <- job:
			continue
		default:
		}
		if m.policy == MultiSinkFailFast {
			c.jobs <- job
			continue
		}
		m.failed(c, r, errQueueFull)
	}
	return m.fatal()
}

// Flush implements stream.Sink. It waits until every child has drained its
// queue and flushed, flushing the children in parallel so a slow one adds its
// own time once rather than to every other child's, and returns anything that
// must stop the stream.
func (m *MultiSink) Flush() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.closed {
		return nil
	}
	acks := make([]chan error, len(m.children))
	for i, c := range m.children {
		acks[i] = make(chan error, 1)
		c.jobs <- multiJob{flush: true, ack: acks[i]}
	}
	var errs []error
	for _, ack := range acks {
		if err := <-ack; err != nil {
			errs = append(errs, err)
		}
	}
	if err := m.fatal(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// Close drains every queue, stops the workers and releases every child that
// owns a resource. Tailer.Drain has already flushed the chain by the time
// Close is called; individual sinks such as the Elasticsearch sink also flush
// on Close, which makes this safe for callers that use MultiSink directly.
// A child's close failure is returned, except under best-effort, which
// reports it through OnError like any other failure of that child. It is
// safe to call more than once.
func (m *MultiSink) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	for _, c := range m.children {
		close(c.jobs)
	}
	m.mu.Unlock()

	var errs []error
	for _, c := range m.children {
		<-c.done
		closer, ok := c.sink.(io.Closer)
		if !ok {
			continue
		}
		if err := closer.Close(); err != nil {
			err = fmt.Errorf("%s: %w", c.name, err)
			// Closing often flushes a last batch. Under best-effort that
			// child's failure is dropped like any other of its deliveries.
			if m.policy == MultiSinkBestEffort {
				m.observe(err)
				continue
			}
			errs = append(errs, err)
		}
	}
	if m.unregister != nil {
		if err := m.unregister(); err != nil {
			errs = append(errs, fmt.Errorf("multi sink: unregistering the breaker gauge: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Dropped reports how many deliveries best-effort discarded.
func (m *MultiSink) Dropped() int64 { return m.dropped.Load() }

// BreakerStates reports each child's circuit breaker state, by position.
func (m *MultiSink) BreakerStates() []BreakerState {
	out := make([]BreakerState, len(m.children))
	for i, c := range m.children {
		out[i] = c.breaker.State()
	}
	return out
}

// run delivers one child's queue until it is closed and drained.
func (m *MultiSink) run(c *multiChild) {
	defer close(c.done)
	for job := range c.jobs {
		if job.flush {
			job.ack <- m.flushChild(c)
			continue
		}
		var err error
		if c.breaker.allow() {
			err = c.sink.Emit(job.record)
			m.observeTransition(c, c.breaker.record(err))
		} else {
			err = ErrCircuitOpen
		}
		if err != nil {
			m.failed(c, job.record, err)
		}
	}
}

// flushChild flushes one child. A child whose breaker is open has taken
// nothing since it opened, so it is not asked to flush, which would only wait
// on a destination already known to be down. Under best-effort a flush
// failure is reported and dropped, like any other failure of that child.
func (m *MultiSink) flushChild(c *multiChild) error {
	if c.breaker.State() == BreakerOpen {
		return nil
	}
	err := c.sink.Flush()
	if err == nil {
		return nil
	}
	err = fmt.Errorf("%s: flushing: %w", c.name, err)
	if m.policy == MultiSinkBestEffort {
		m.observe(err)
		return nil
	}
	return err
}

// failed applies the policy to one delivery a child did not take.
func (m *MultiSink) failed(c *multiChild, r stream.Record, cause error) {
	err := fmt.Errorf("%s: record %s: %w", c.name, r.ID, cause)
	switch m.policy {
	case MultiSinkBestEffort:
		m.dropped.Add(1)
		m.observe(fmt.Errorf("multi sink: dropped delivery: %w", err))
	case MultiSinkDLQ:
		m.dlqMu.Lock()
		dlqErr := m.opts.OnFailure(r, err)
		m.dlqMu.Unlock()
		if dlqErr != nil {
			m.fail(errors.Join(err, fmt.Errorf("dead letter queue: %w", dlqErr)))
		}
	default:
		m.fail(err)
	}
}

func (m *MultiSink) fail(err error) {
	m.failMu.Lock()
	defer m.failMu.Unlock()
	if m.failure == nil {
		m.failure = fmt.Errorf("multi sink: %w", err)
	}
}

func (m *MultiSink) fatal() error {
	m.failMu.Lock()
	defer m.failMu.Unlock()
	return m.failure
}

func (m *MultiSink) observe(err error) {
	if m.opts.OnError != nil {
		m.opts.OnError(err)
	}
}

func (m *MultiSink) observeTransition(c *multiChild, t breakerTransition) {
	if t.from == t.to {
		return
	}
	m.observe(fmt.Errorf("multi sink: %s: circuit breaker %s -> %s", c.name, t.from, t.to))
}

// DeadLetterTo returns an OnFailure for MultiSinkDLQ that appends one
// DLQEntry per failed delivery to w, as a JSON line with stage "delivery":
// the same format the DLQ sink writes and `prism dlq replay` reads, so the
// deliveries a child could not take can be replayed once it is back. Each
// entry is written with a single Write, so with w an *os.File nothing waits
// in a buffer for the next crash. now stamps the entries; nil means
// time.Now.
func DeadLetterTo(w io.Writer, now func() time.Time) func(stream.Record, error) error {
	if now == nil {
		now = time.Now
	}
	enc := json.NewEncoder(w)
	return func(r stream.Record, cause error) error {
		record := r
		entry := DLQEntry{
			Kind:     DLQKind,
			FailedAt: now().UTC().Format(time.RFC3339Nano),
			Stage:    DLQStageDelivery,
			Error:    cause.Error(),
			Record:   &record,
			Version:  "1",
			Attempts: 1,
		}
		if err := enc.Encode(entry); err != nil {
			return fmt.Errorf("dead letter for record %s: %w", r.ID, err)
		}
		return nil
	}
}

// BreakerState is a child's circuit breaker state, as exported by the
// prism.sink.breaker.state gauge.
type BreakerState int

const (
	// BreakerClosed passes every delivery to the child.
	BreakerClosed BreakerState = iota
	// BreakerHalfOpen lets the next delivery through as a probe: success
	// closes the breaker, failure opens it again.
	BreakerHalfOpen
	// BreakerOpen rejects deliveries without calling the child until the
	// cooldown has passed.
	BreakerOpen
)

func (s BreakerState) String() string {
	switch s {
	case BreakerClosed:
		return "closed"
	case BreakerHalfOpen:
		return "half-open"
	case BreakerOpen:
		return "open"
	}
	return fmt.Sprintf("BreakerState(%d)", int(s))
}

// breaker is a consecutive-failure circuit breaker. Each child's worker is
// its only caller of allow and record, so deliveries are never concurrent;
// the mutex is for State, which metrics read from another goroutine.
type breaker struct {
	threshold int // <= 0 disables the breaker
	cooldown  time.Duration
	now       func() time.Time

	mu       sync.Mutex
	open     bool
	probing  bool
	failures int
	openedAt time.Time
}

type breakerTransition struct{ from, to BreakerState }

// State reports the breaker's state. An open breaker whose cooldown has
// passed reports half-open: its next delivery is the probe.
func (b *breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stateLocked()
}

func (b *breaker) stateLocked() BreakerState {
	switch {
	case b.probing:
		return BreakerHalfOpen
	case !b.open:
		return BreakerClosed
	case b.now().Sub(b.openedAt) >= b.cooldown:
		return BreakerHalfOpen
	default:
		return BreakerOpen
	}
}

// allow reports whether the next delivery may be attempted. Once an open
// breaker's cooldown has passed, it admits exactly one probe.
func (b *breaker) allow() bool {
	if b.threshold <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.stateLocked() {
	case BreakerClosed:
		return true
	case BreakerHalfOpen:
		b.probing = true
		return true
	default:
		return false
	}
}

// record updates the breaker with the outcome of an allowed delivery.
func (b *breaker) record(err error) breakerTransition {
	if b.threshold <= 0 {
		return breakerTransition{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	from := b.stateLocked()
	if err == nil {
		b.open, b.probing, b.failures = false, false, 0
	} else {
		b.failures++
		if b.probing || b.failures >= b.threshold {
			b.open, b.probing = true, false
			b.openedAt = b.now()
		}
	}
	return breakerTransition{from: from, to: b.stateLocked()}
}
