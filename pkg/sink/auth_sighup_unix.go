//go:build !windows

package sink

import (
	"os"
	"os/signal"
	"syscall"
)

func notifySIGHUP() chan os.Signal {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)
	return ch
}

func stopSignal(ch chan os.Signal) {
	signal.Stop(ch)
}
