package stream

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSyncDirSucceedsOnCurrentPlatform(t *testing.T) {
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("syncDir() error = %v", err)
	}
}

func TestAtomicWritersSyncParentDirectory(t *testing.T) {
	sink := func() func() {
		calls := 0
		reset := setSyncDirHook(func(string) error {
			calls++
			return nil
		})
		return func() {
			reset()
			if calls == 0 {
				t.Fatal("atomic replacement did not sync the parent directory")
			}
		}
	}

	t.Run("state file", func(t *testing.T) {
		check := sink()
		sf, err := OpenStateFile(filepath.Join(t.TempDir(), "state.json"))
		if err != nil {
			t.Fatalf("OpenStateFile() error = %v", err)
		}
		if err := sf.Save(State{Source: "events", Ledger: 1, PagingToken: "p1", LastID: "p1"}); err != nil {
			t.Fatalf("Save() error = %v", err)
		}
		check()
	})

	t.Run("cursor metadata store", func(t *testing.T) {
		check := sink()
		store, err := NewFileMetadataStore(filepath.Join(t.TempDir(), "cursor.jsonl"))
		if err != nil {
			t.Fatalf("NewFileMetadataStore() error = %v", err)
		}
		ctx := context.Background()
		if err := store.Append(ctx, CursorMetadata{Key: "events", Cursor: "c1", Ledger: 1, RecordedAt: time.Now().UTC()}); err != nil {
			t.Fatalf("Append() error = %v", err)
		}
		if _, err := store.Prune(ctx, PrunePolicy{Keep: 10}); err != nil {
			t.Fatalf("Prune() error = %v", err)
		}
		check()
	})

	t.Run("encrypted state store", func(t *testing.T) {
		check := sink()
		store, err := NewEncryptedStateStore(filepath.Join(t.TempDir(), "enc.jsonl"),
			&PassphraseKeySource{Passphrase: "test-passphrase"})
		if err != nil {
			t.Fatalf("NewEncryptedStateStore() error = %v", err)
		}
		ctx := context.Background()
		if err := store.Append(ctx, CursorMetadata{Key: "events", Cursor: "c1", Ledger: 1, RecordedAt: time.Now().UTC()}); err != nil {
			t.Fatalf("Append() error = %v", err)
		}
		if _, err := store.Prune(ctx, PrunePolicy{Keep: 10}); err != nil {
			t.Fatalf("Prune() error = %v", err)
		}
		check()
	})
}
