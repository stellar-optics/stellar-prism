//go:build !windows

package cli

import (
	"os"
	"os/signal"
	"syscall"
)

// rewindSignal asks a running stream to step back.
//
// SIGUSR2 is used because SIGUSR1 already belongs to the stack-dump
// handler, and a rewind is a request rather than an emergency.
const rewindSignal = syscall.SIGUSR2

// notifyRewindSignals starts delivering rewind signals.
//
// The caller owns the returned channel and must stop it with signal.Stop,
// which the watcher does when it is closed.
func notifyRewindSignals() chan os.Signal {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, rewindSignal)
	return signals
}
