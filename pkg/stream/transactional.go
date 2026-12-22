package stream

import (
	"context"
	"errors"
)

// ErrLeaseLost reports that this instance no longer holds the HA lease it
// started a transactional batch under. The batch is rolled back and the cursor
// is not advanced.
var ErrLeaseLost = errors.New("lease lost: refusing to commit transactional batch")

// TransactionalCursorLoader is optionally implemented by a TransactionalSink
// that can restore the cursor it persists alongside records. The key matches
// Options.StoreKey (or the source name).
//
// LoadCursor returns ErrNoCursor when nothing has been committed for key yet.
type TransactionalCursorLoader interface {
	LoadCursor(ctx context.Context, key string) (CursorState, error)
}

// TransactionalCursorToggle is optionally implemented by a sink whose
// transactional support is opt-in. When it returns false the tailer keeps the
// ordinary non-transactional path even though the type implements
// TransactionalSink.
type TransactionalCursorToggle interface {
	TransactionalCursorEnabled() bool
}

// RollbackTx is optionally implemented by a transaction returned from
// BeginBatch. The tailer calls Rollback when emitting fails, when the lease is
// lost before commit, or when CommitWithCursor fails. A transaction that has
// already ended should return nil for its rollback.
type RollbackTx interface {
	Rollback(ctx context.Context) error
}

// FenceToken identifies the HA lease term a transactional batch belongs to.
// A sink that shares a database with the lease can verify the row inside the
// same transaction that writes records and the cursor.
type FenceToken struct {
	Holder string
	Epoch  uint64
}

// FencedTransactionalSink is optionally implemented by a TransactionalSink
// that can check an HA lease fence as part of its commit transaction.
type FencedTransactionalSink interface {
	BeginBatchWithFence(ctx context.Context, fence FenceToken) (Tx, error)
}

// rollbackTx calls Rollback when the transaction supports it, ignoring a
// context cancellation because the rollback itself must still be attempted.
func rollbackTx(tx Tx, ctx context.Context) error {
	if rb, ok := tx.(RollbackTx); ok {
		if ctx == nil {
			ctx = context.Background()
		}
		return rb.Rollback(context.WithoutCancel(ctx))
	}
	return nil
}

// transactionalSink returns the TransactionalSink the tailer should use, or
// nil when the sink is not transactional or has it disabled.
func transactionalSink(sink Sink) TransactionalSink {
	ts, ok := sink.(TransactionalSink)
	if !ok {
		return nil
	}
	if toggle, ok := sink.(TransactionalCursorToggle); ok && !toggle.TransactionalCursorEnabled() {
		return nil
	}
	return ts
}

// transactionalLoader returns a loader for the sink, checking the sink itself
// and then the TransactionalSink value.
func transactionalLoader(sink Sink, ts TransactionalSink) TransactionalCursorLoader {
	if loader, ok := sink.(TransactionalCursorLoader); ok {
		return loader
	}
	if loader, ok := ts.(TransactionalCursorLoader); ok {
		return loader
	}
	return nil
}
