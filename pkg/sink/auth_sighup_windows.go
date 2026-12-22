//go:build windows

package sink

import "os"

func notifySIGHUP() chan os.Signal {
	return nil
}

func stopSignal(chan os.Signal) {}
