//go:build windows

package cli

import (
	"errors"
	"os"
	"testing"
)

// testRewindSignal is unused on Windows: the tests that read it are skipped.
var testRewindSignal os.Signal = os.Interrupt

func sigtermSelf() error {
	return errors.New("a process cannot send itself SIGTERM on Windows")
}

// skipWithoutUnixSignals skips tests that deliver a real SIGTERM or SIGUSR2 to
// the test process, which Windows has no equivalent of.
func skipWithoutUnixSignals(t *testing.T) {
	t.Helper()
	t.Skip("delivers a Unix signal to the test process; not supported on Windows")
}
