//go:build !windows

package cli

import (
	"os"
	"syscall"
	"testing"
)

// testRewindSignal is the signal the rewind watcher listens for.
var testRewindSignal os.Signal = rewindSignal

// sigtermSelf delivers SIGTERM to the test process, the way an orchestrator
// interrupts a running command.
func sigtermSelf() error {
	return syscall.Kill(syscall.Getpid(), syscall.SIGTERM)
}

// skipWithoutUnixSignals is a no-op where the platform can signal itself.
func skipWithoutUnixSignals(t *testing.T) {
	t.Helper()
}
