package stream_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func checkpoint(key, cursor string, ledger uint32, at time.Time) stream.CursorMetadata {
	return stream.CursorMetadata{Key: key, Cursor: cursor, Ledger: ledger, RecordedAt: at.UTC()}
}

func TestDetectStateFileFormat(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	ctx := context.Background()
	at := time.Unix(1700000000, 0)

	single := filepath.Join(dir, "single.json")
	if err := mustOpenState(t, single).Save(stream.State{Source: "events", Ledger: 5, PagingToken: "p"}); err != nil {
		t.Fatal(err)
	}
	shared := filepath.Join(dir, "shared.json")
	sf, err := stream.OpenStateFileWithOptions(shared, stream.StateFileOptions{StreamID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Save(stream.State{Source: "events", Ledger: 5, PagingToken: "p"}); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(dir, "cursors.jsonl")
	plain, err := stream.NewFileMetadataStore(journal)
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.Append(ctx, checkpoint("k", "c", 1, at)); err != nil {
		t.Fatal(err)
	}
	encrypted := filepath.Join(dir, "cursors.enc")
	enc, err := stream.NewEncryptedStateStore(encrypted, &stream.PassphraseKeySource{Passphrase: "pw", Iterations: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.Append(ctx, checkpoint("k", "c", 1, at)); err != nil {
		t.Fatal(err)
	}
	garbage := filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(garbage, []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		path    string
		want    stream.StateFileFormat
		wantErr bool
	}{
		{path: filepath.Join(dir, "missing.json"), want: stream.StateFileMissing},
		{path: single, want: stream.StateFileDocument},
		{path: shared, want: stream.StateFileDocument},
		{path: journal, want: stream.StateFileJournal},
		{path: encrypted, want: stream.StateFileEncryptedJournal},
		{path: garbage, wantErr: true},
	}
	for _, tc := range tests {
		got, err := stream.DetectStateFileFormat(tc.path)
		if (err != nil) != tc.wantErr {
			t.Errorf("DetectStateFileFormat(%s) error = %v, want error %v", filepath.Base(tc.path), err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("DetectStateFileFormat(%s) = %q, want %q", filepath.Base(tc.path), got, tc.want)
		}
	}
}

func TestUpdateStateDocumentKeepsOtherStreams(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "shared.json")
	for _, id := range []string{"a", "b", "c"} {
		sf, err := stream.OpenStateFileWithOptions(path, stream.StateFileOptions{StreamID: id})
		if err != nil {
			t.Fatal(err)
		}
		if err := sf.Save(stream.State{Source: "events", Ledger: 7, PagingToken: "p-" + id}); err != nil {
			t.Fatal(err)
		}
	}

	if err := stream.UpdateStateDocument(path, func(doc *stream.StateDocument) error {
		delete(doc.Streams, "b")
		return nil
	}); err != nil {
		t.Fatalf("UpdateStateDocument() error = %v", err)
	}
	doc, err := stream.ReadStateDocument(path)
	if err != nil {
		t.Fatalf("ReadStateDocument() error = %v", err)
	}
	if !doc.Partitioned || !reflect.DeepEqual(doc.StreamIDs(), []string{"a", "c"}) {
		t.Fatalf("streams = %v (partitioned %v), want a and c in a shared file", doc.StreamIDs(), doc.Partitioned)
	}
	// What remains still loads through the tailer's own API.
	sf, err := stream.OpenStateFileWithOptions(path, stream.StateFileOptions{StreamID: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if st, err := sf.Load(); err != nil || st.PagingToken != "p-c" {
		t.Fatalf("Load(c) = %+v, %v; want the untouched position", st, err)
	}

	// Removing the last streams removes the file.
	if err := stream.UpdateStateDocument(path, func(doc *stream.StateDocument) error {
		doc.Streams = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat after removing every stream: %v, want the file gone", err)
	}
}

func TestUpdateStateDocumentWritesASingleStreamFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "single.json")
	want := stream.State{Source: "ledgers", Ledger: 42, PagingToken: "0000000042", Cursor: "0000000042", CheckpointMode: "page"}
	if err := stream.UpdateStateDocument(path, func(doc *stream.StateDocument) error {
		doc.Streams = map[string]stream.State{stream.LegacyStreamID: want}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, err := mustOpenState(t, path).Load()
	if err != nil {
		t.Fatalf("a single-stream reader cannot load the file: %v", err)
	}
	if got.Source != want.Source || got.Ledger != want.Ledger || got.PagingToken != want.PagingToken {
		t.Errorf("Load() = %+v, want %+v", got, want)
	}

	err = stream.UpdateStateDocument(path, func(doc *stream.StateDocument) error {
		doc.Streams = map[string]stream.State{"a": want, "b": want}
		return nil
	})
	if err == nil {
		t.Error("two streams in a single-stream document: error = nil, want a refusal")
	}
}

func TestFileJournalScanAndReplace(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "cursors.jsonl")
	at := time.Unix(1700000000, 0)
	data := `{"key":"a","cursor":"c1","ledger":1,"recorded_at":"2023-11-14T22:13:20Z"}
{"key":"a","cursor":"c2","led
{"key":"b","cursor":"c3","ledger":3,"recorded_at":"2023-11-14T22:13:20Z"}
`
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := stream.NewSharedFileMetadataStore(path)
	if err != nil {
		t.Fatal(err)
	}
	scan, err := store.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan() error = %v", err)
	}
	if len(scan.Entries) != 2 || !reflect.DeepEqual(scan.Malformed, []int{2}) {
		t.Fatalf("Scan() = %d entries, malformed %v; want 2 entries and line 2 malformed", len(scan.Entries), scan.Malformed)
	}

	want := []stream.CursorMetadata{checkpoint("x", "c9", 9, at)}
	if err := store.Replace(ctx, want); err != nil {
		t.Fatalf("Replace() error = %v", err)
	}
	got, err := store.All(ctx)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("All() = %v, %v; want %v", got, err, want)
	}
	if latest, ok, err := store.Latest(ctx, "x"); err != nil || !ok || latest.Cursor != "c9" {
		t.Errorf("Latest(x) = %v, %v, %v; want the replaced checkpoint", latest, ok, err)
	}
}

func TestEncryptedJournalReplaceAndRekey(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "cursors.enc")
	oldKey := &stream.PassphraseKeySource{Passphrase: "old", Iterations: 1000}
	newKey := &stream.PassphraseKeySource{Passphrase: "new", Iterations: 1000}
	at := time.Unix(1700000000, 0)

	store, err := stream.NewEncryptedStateStore(path, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	entries := []stream.CursorMetadata{checkpoint("a", "c1", 1, at), checkpoint("b", "c2", 2, at)}
	if err := store.Replace(ctx, entries); err != nil {
		t.Fatalf("Replace() error = %v", err)
	}
	n, err := store.Rekey(ctx, newKey)
	if err != nil || n != 2 {
		t.Fatalf("Rekey() = %d, %v; want 2 entries re-encrypted", n, err)
	}

	withNew, err := stream.NewEncryptedStateStore(path, newKey)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := withNew.All(ctx); err != nil || !reflect.DeepEqual(got, entries) {
		t.Fatalf("All() with the new key = %v, %v; want %v", got, err, entries)
	}
	withOld, err := stream.NewEncryptedStateStore(path, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := withOld.All(ctx); !errors.Is(err, stream.ErrStateAuthentication) {
		t.Errorf("All() with the old key error = %v, want ErrStateAuthentication", err)
	}
}

func TestEncryptJournalConvertsAPlaintextJournal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "cursors.jsonl")
	plain, err := stream.NewFileMetadataStore(path)
	if err != nil {
		t.Fatal(err)
	}
	want := []stream.CursorMetadata{checkpoint("a", "c1", 1, time.Unix(1700000000, 0))}
	if err := plain.Replace(ctx, want); err != nil {
		t.Fatal(err)
	}
	key := &stream.PassphraseKeySource{Passphrase: "pw", Iterations: 1000}
	if n, err := stream.EncryptJournal(ctx, path, key); err != nil || n != 1 {
		t.Fatalf("EncryptJournal() = %d, %v", n, err)
	}
	if format, err := stream.DetectStateFileFormat(path); err != nil || format != stream.StateFileEncryptedJournal {
		t.Fatalf("format after EncryptJournal = %q, %v; want an encrypted journal", format, err)
	}
	enc, err := stream.NewEncryptedStateStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := enc.All(ctx); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("All() = %v, %v; want %v", got, err, want)
	}
}
