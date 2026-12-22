package sink

import (
	"testing"
	"time"
)

func TestBackoffDelay(t *testing.T) {
	t.Parallel()

	if got := backoffDelay(100*time.Millisecond, time.Second, 1, 0); got != 100*time.Millisecond {
		t.Errorf("attempt 1 = %s, want 100ms", got)
	}
	if got := backoffDelay(100*time.Millisecond, time.Second, 3, 0); got != 400*time.Millisecond {
		t.Errorf("attempt 3 = %s, want 400ms", got)
	}
	if got := backoffDelay(100*time.Millisecond, time.Second, 10, 0); got != time.Second {
		t.Errorf("attempt 10 = %s, want the cap", got)
	}
	if got := backoffDelay(2*time.Second, time.Second, 1, 0); got != time.Second {
		t.Errorf("initial above the cap = %s, want the cap", got)
	}
	if got := backoffDelay(100*time.Millisecond, 150*time.Millisecond, 2, 0); got != 150*time.Millisecond {
		t.Errorf("attempt 2 with a narrow cap = %s, want the cap", got)
	}

	// Jitter stays within the configured fraction of the base delay.
	for range 100 {
		got := backoffDelay(100*time.Millisecond, time.Second, 1, 0.2)
		if got < 80*time.Millisecond || got > 120*time.Millisecond {
			t.Fatalf("jittered delay = %s, want within +/-20%% of 100ms", got)
		}
	}
}
