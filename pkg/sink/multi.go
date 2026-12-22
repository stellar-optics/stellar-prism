package sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type MultiSinkPolicy string

const (
	MultiSinkAbortAll       MultiSinkPolicy = "abort-all"
	MultiSinkContinueAndDLQ MultiSinkPolicy = "continue-and-dlq"
)

type MultiSinkOptions struct {
	Policy MultiSinkPolicy
	// OnFailure persists a failed delivery when Policy is ContinueAndDLQ.
	// Returning an error keeps the record pending and prevents cursor advance.
	OnFailure func(stream.Record, error) error
}

// MultiSink delivers a record to every sink exactly once per successful sink.
// A retry of the same record only calls sinks that have not acknowledged it,
// avoiding duplicate writes to successful sinks while retaining the cursor
// until each required delivery has completed.
type MultiSink struct {
	sinks   []stream.Sink
	opts    MultiSinkOptions
	mu      sync.Mutex
	pending map[string]map[int]struct{}
}

func NewMultiSink(sinks []stream.Sink, opts MultiSinkOptions) (*MultiSink, error) {
	if opts.Policy == "" {
		opts.Policy = MultiSinkAbortAll
	}
	if opts.Policy != MultiSinkAbortAll && opts.Policy != MultiSinkContinueAndDLQ {
		return nil, fmt.Errorf("multi sink: invalid policy %q", opts.Policy)
	}
	return &MultiSink{sinks: append([]stream.Sink(nil), sinks...), opts: opts, pending: make(map[string]map[int]struct{})}, nil
}

func (m *MultiSink) Emit(r stream.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := r.ID
	if key == "" {
		key = fmt.Sprintf("%p", &r)
	}
	pending := m.pending[key]
	if pending == nil {
		pending = make(map[int]struct{}, len(m.sinks))
		for i := range m.sinks {
			pending[i] = struct{}{}
		}
	}
	var failures []error
	for i := range pending {
		if err := m.sinks[i].Emit(r); err != nil {
			failures = append(failures, fmt.Errorf("sink %d: %w", i, err))
			continue
		}
		delete(pending, i)
	}
	if len(failures) == 0 {
		delete(m.pending, key)
		return nil
	}
	err := errors.Join(failures...)
	if m.opts.Policy == MultiSinkContinueAndDLQ && m.opts.OnFailure != nil {
		dlqErr := m.opts.OnFailure(r, err)
		if dlqErr == nil {
			delete(m.pending, key)
			return nil
		}
		return errors.Join(err, fmt.Errorf("dead letter queue: %w", dlqErr))
	}
	m.pending[key] = pending
	return fmt.Errorf("multi sink: %w", err)
}

// transactionalChild returns the first child that has transactional cursor
// support enabled, if any. MultiSink can then commit records and the cursor in
// that child's database transaction while delivering to the other children on
// a best-effort (at-least-once) basis.
func (m *MultiSink) transactionalChild() (int, stream.TransactionalSink) {
	for i, s := range m.sinks {
		ts, ok := s.(stream.TransactionalSink)
		if !ok {
			continue
		}
		if toggle, ok := s.(stream.TransactionalCursorToggle); ok && !toggle.TransactionalCursorEnabled() {
			continue
		}
		return i, ts
	}
	return -1, nil
}

// TransactionalCursorEnabled reports whether any child has transactional cursor
// mode enabled.
func (m *MultiSink) TransactionalCursorEnabled() bool {
	_, ts := m.transactionalChild()
	return ts != nil
}

// LoadCursor delegates to the transactional child's loader.
func (m *MultiSink) LoadCursor(ctx context.Context, key string) (stream.CursorState, error) {
	i, ts := m.transactionalChild()
	if ts == nil {
		return stream.CursorState{}, ErrTransactionalCursorDisabled
	}
	var loader stream.TransactionalCursorLoader
	if l, ok := m.sinks[i].(stream.TransactionalCursorLoader); ok {
		loader = l
	} else if l, ok := ts.(stream.TransactionalCursorLoader); ok {
		loader = l
	}
	if loader == nil {
		return stream.CursorState{}, errors.New("multi sink: transactional child cannot load cursors")
	}
	return loader.LoadCursor(ctx, key)
}

// BeginBatch opens a batch on the transactional child. Other children receive
// records through their ordinary Emit method as part of the same page emit.
func (m *MultiSink) BeginBatch(ctx context.Context) (stream.Tx, error) {
	return m.beginBatch(ctx, nil)
}

// BeginBatchWithFence delegates the lease fence to a transactional child that
// supports it, and otherwise opens an ordinary batch.
func (m *MultiSink) BeginBatchWithFence(ctx context.Context, fence stream.FenceToken) (stream.Tx, error) {
	return m.beginBatch(ctx, &fence)
}

func (m *MultiSink) beginBatch(ctx context.Context, fence *stream.FenceToken) (stream.Tx, error) {
	i, ts := m.transactionalChild()
	if ts == nil {
		return nil, ErrTransactionalCursorDisabled
	}
	var (
		child stream.Tx
		err   error
	)
	if fence != nil {
		if fenced, ok := m.sinks[i].(stream.FencedTransactionalSink); ok {
			child, err = fenced.BeginBatchWithFence(ctx, *fence)
		} else if fenced, ok := ts.(stream.FencedTransactionalSink); ok {
			child, err = fenced.BeginBatchWithFence(ctx, *fence)
		} else {
			child, err = ts.BeginBatch(ctx)
		}
	} else {
		child, err = ts.BeginBatch(ctx)
	}
	if err != nil {
		return nil, err
	}
	return &multiTx{parent: m, childIndex: i, child: child}, nil
}

type multiTx struct {
	parent     *MultiSink
	childIndex int
	child      stream.Tx
	closed     bool
}

func (t *multiTx) Emit(r stream.Record) error {
	if t.closed {
		return errors.New("multi sink: transaction is already finished")
	}
	for i, s := range t.parent.sinks {
		if i == t.childIndex {
			if err := t.child.Emit(r); err != nil {
				return fmt.Errorf("transactional sink %d: %w", i, err)
			}
			continue
		}
		if err := s.Emit(r); err != nil {
			return fmt.Errorf("sink %d: %w", i, err)
		}
	}
	return nil
}

func (t *multiTx) CommitWithCursor(ctx context.Context, cursor stream.CursorState) error {
	if t.closed {
		return errors.New("multi sink: transaction is already finished")
	}
	err := t.child.CommitWithCursor(ctx, cursor)
	t.closed = true
	return err
}

func (t *multiTx) Rollback(ctx context.Context) error {
	if t.closed {
		return nil
	}
	t.closed = true
	if rb, ok := t.child.(stream.RollbackTx); ok {
		return rb.Rollback(ctx)
	}
	return nil
}

func (m *MultiSink) Flush() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	for i, s := range m.sinks {
		if err := s.Flush(); err != nil {
			errs = append(errs, fmt.Errorf("sink %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// Close releases every child that owns a resource. Tailer.Drain has already
// flushed the chain by the time Close is called; individual sinks such as the
// Elasticsearch sink also flush on Close, which makes this safe for callers
// that use MultiSink directly.
func (m *MultiSink) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	for i, s := range m.sinks {
		closer, ok := s.(io.Closer)
		if !ok {
			continue
		}
		if err := closer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("sink %d: %w", i, err))
		}
	}
	return errors.Join(errs...)
}
