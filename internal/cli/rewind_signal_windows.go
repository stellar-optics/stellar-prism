//go:build windows

package cli

import "os"

// notifyRewindSignals returns a channel that never delivers. Windows has no
// SIGUSR2, so a rewind cannot be requested by signal there; the channel keeps
// the watcher's contract (the caller may signal.Stop it) without registering
// anything.
func notifyRewindSignals() chan os.Signal {
	return make(chan os.Signal, 1)
}
