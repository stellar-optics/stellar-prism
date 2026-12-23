package sink_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestDLQDirectoryPermissionsAndAtomicWrite(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("permission bits not portable on windows")
	}
	dir := filepath.Join(t.TempDir(), "dlq")
	dlq, err := sink.NewDLQ(stream.SinkFunc(func(stream.Record) error { return errBoom }), nil, sink.DLQOptions{
		Directory: dir,
		Now:       fixedClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
	})
	if err != nil {
		t.Fatalf("NewDLQ: %v", err)
	}
	if err := dlq.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit: %v", err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Fatalf("dir mode = %o, want 0700", got)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("entries=%d want 1", len(entries))
	}
	name := entries[0].Name()
	if filepath.Ext(name) != ".json" {
		t.Fatalf("unexpected entry %s", name)
	}
	finfo, err := entries[0].Info()
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if got := finfo.Mode().Perm(); got != 0o600 {
		t.Fatalf("file mode = %o, want 0600", got)
	}

	// no temp files left behind
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}

	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var entry sink.DLQEntry
	if err := json.Unmarshal(b, &entry); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if entry.Stage != sink.DLQStageDelivery {
		t.Fatalf("stage=%s", entry.Stage)
	}
}

func TestDLQConcurrentWritesUniqueFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "dlq")
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	dlq, err := sink.NewDLQ(stream.SinkFunc(func(stream.Record) error { return errBoom }), nil, sink.DLQOptions{
		Directory: dir,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewDLQ: %v", err)
	}

	const n = 20
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			r := eventRecord()
			r.ID = "same-id"
			errs <- dlq.Emit(r)
		}(i)
	}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("emit: %v", err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) != n {
		t.Fatalf("entries=%d want %d", len(entries), n)
	}
	seen := map[string]bool{}
	for _, e := range entries {
		if seen[e.Name()] {
			t.Fatalf("duplicate name %s", e.Name())
		}
		seen[e.Name()] = true
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if !bytes.Contains(b, []byte("\"kind\"")) {
			t.Fatalf("unexpected content")
		}
	}
}
