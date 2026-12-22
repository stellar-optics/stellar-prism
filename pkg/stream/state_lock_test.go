package stream

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// TestStateFileSharedLoadWaitsForTheLock checks that a shared state file is
// read under the same cross-process lock as it is written. A Load issued
// while another holder has <path>.lock must wait for it, so a reader never
// holds the file open while another process replaces it, which Windows
// refuses, and never sees the file mid-replace.
func TestStateFileSharedLoadWaitsForTheLock(t *testing.T) {
	switch runtime.GOOS {
	case "solaris", "illumos", "aix":
		t.Skip("fcntl record locks never exclude another descriptor of the same process")
	}
	t.Parallel()

	path := filepath.Join(t.TempDir(), "shared.json")
	sf, err := OpenStateFileWithOptions(path, StateFileOptions{StreamID: "events_a"})
	if err != nil {
		t.Fatalf("OpenStateFileWithOptions() error = %v", err)
	}
	if err := sf.Save(State{Source: "events", Ledger: 7, PagingToken: "t7"}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	// Another holder, standing in for a second prism process: a separate
	// descriptor on the lock file, exactly what withFileLock opens.
	other, err := os.OpenFile(sf.lockPath(), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := lockFile(other, true, true); err != nil {
		t.Fatalf("taking the lock: %v", err)
	}

	type result struct {
		st  State
		err error
	}
	loaded := make(chan result, 1)
	go func() {
		st, err := sf.Load()
		loaded <- result{st, err}
	}()

	select {
	case r := <-loaded:
		t.Fatalf("Load() returned %+v, %v while another holder had the lock", r.st, r.err)
	case <-time.After(200 * time.Millisecond):
	}

	if err := unlockFile(other); err != nil {
		t.Fatalf("releasing the lock: %v", err)
	}
	select {
	case r := <-loaded:
		if r.err != nil {
			t.Fatalf("Load() error = %v", r.err)
		}
		if r.st.Ledger != 7 || r.st.PagingToken != "t7" {
			t.Errorf("Load() = ledger %d / %q, want 7 / t7", r.st.Ledger, r.st.PagingToken)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Load() still waiting after the lock was released")
	}
}

// TestStateFileSingleStreamLoadTakesNoLock checks the other side: a
// single-stream file belongs to one process, so reading it neither waits on
// nor creates a lock file.
func TestStateFileSingleStreamLoadTakesNoLock(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	sf, err := OpenStateFile(path)
	if err != nil {
		t.Fatalf("OpenStateFile() error = %v", err)
	}
	if err := sf.Save(State{Source: "events", Ledger: 3, PagingToken: "t3"}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	if _, err := sf.Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if _, err := os.Stat(path + ".lock"); !os.IsNotExist(err) {
		t.Errorf("a single-stream state file left a lock file beside it (stat error %v)", err)
	}
}
