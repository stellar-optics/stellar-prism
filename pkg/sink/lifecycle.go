package sink

import (
	"fmt"
	"os"
	"sync/atomic"
)

// closeOnce tracks whether a sink has been closed.
//
// The stream.Sink contract is that a closed sink refuses records rather than
// accepting one it can no longer deliver, and that closing twice is
// harmless. A sink embeds closeOnce, checks checkOpen at the top of Emit and
// EmitBatch, and calls markClosed first thing in Close, so the client it
// wraps is released exactly once.
type closeOnce struct{ closed atomic.Bool }

// markClosed records the close and reports whether this call did it. A false
// result means the sink was already closed and Close should return nil.
func (c *closeOnce) markClosed() bool { return c.closed.CompareAndSwap(false, true) }

// checkOpen returns an error naming the sink once it has been closed. The
// error wraps os.ErrClosed, so callers can recognise it with errors.Is.
func (c *closeOnce) checkOpen(name string) error {
	if c.closed.Load() {
		return fmt.Errorf("%s: emit after close: %w", name, os.ErrClosed)
	}
	return nil
}
