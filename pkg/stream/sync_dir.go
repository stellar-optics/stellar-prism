package stream

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"sync"
)

// syncDirHook is an injectable seam used by tests to observe directory syncs
// without depending on the real filesystem. It is nil in production.
var syncDirHook struct {
	mu sync.RWMutex
	fn func(string) error
}

func setSyncDirHook(fn func(string) error) func() {
	syncDirHook.mu.Lock()
	prev := syncDirHook.fn
	syncDirHook.fn = fn
	syncDirHook.mu.Unlock()
	return func() {
		syncDirHook.mu.Lock()
		syncDirHook.fn = prev
		syncDirHook.mu.Unlock()
	}
}

func syncDirForRename(path string) error {
	syncDirHook.mu.RLock()
	fn := syncDirHook.fn
	syncDirHook.mu.RUnlock()
	if fn != nil {
		return fn(path)
	}
	return syncDir(path)
}

// syncDir fsyncs a directory after files inside it were created, renamed or
// removed. The fsync makes the directory entry durable, so a power loss after
// os.Rename cannot leave the name pointing at the old file.
//
// Some filesystems and platforms do not support fsync on a directory
// (Windows returns an invalid-function error). Those errors are ignored: the
// data file itself was already synced, and there is nothing more the program
// can do there.
func syncDir(path string) error {
	if path == "" {
		return nil
	}
	dir, err := os.Open(path)
	if err != nil {
		if runtime.GOOS == "windows" {
			return nil
		}
		return err
	}
	defer func() { _ = dir.Close() }()

	if err := dir.Sync(); err != nil {
		if runtime.GOOS == "windows" || unsupportedDirSync(err) {
			return nil
		}
		return err
	}
	return nil
}

func unsupportedDirSync(err error) bool {
	if err == nil {
		return false
	}
	// EINVAL: not a directory or the filesystem does not support fsync on
	// directories. ENOTSUP/EOPNOTSUPP: operation not supported by this
	// filesystem. EBADF: some platforms do not allow fsync on a directory
	// handle. ENOSYS: the syscall is unavailable.
	for _, target := range []error{fs.ErrInvalid, errors.ErrUnsupported} {
		if errors.Is(err, target) {
			return true
		}
	}
	msg := err.Error()
	for _, sub := range []string{
		"invalid argument",
		"operation not supported",
		"function not implemented",
		"bad file descriptor",
		"incorrect function",
	} {
		if containsFold(msg, sub) {
			return true
		}
	}
	return false
}

func containsFold(s, substr string) bool {
	if len(substr) == 0 {
		return true
	}
	for i := 0; i+len(substr) <= len(s); i++ {
		if equalFoldASCII(s[i:i+len(substr)], substr) {
			return true
		}
	}
	return false
}

func equalFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if 'A' <= ca && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if 'A' <= cb && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}
