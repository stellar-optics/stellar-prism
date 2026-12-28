package stream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// This file holds the whole-store operations behind `prism state`:
// reading, replacing and re-encrypting a store as a unit, rather than one
// stream's position at a time as the tailer does.

// StateFileFormat identifies what a --state-file holds.
type StateFileFormat string

const (
	// StateFileMissing is a path with no file, or an empty file.
	StateFileMissing StateFileFormat = ""
	// StateFileDocument is a JSON state document (StateFile), single-stream
	// (version 1) or shared (version 2).
	StateFileDocument StateFileFormat = "state"
	// StateFileJournal is a plaintext cursor journal (FileMetadataStore):
	// one CursorMetadata JSON object per line.
	StateFileJournal StateFileFormat = "journal"
	// StateFileEncryptedJournal is an encrypted cursor journal
	// (EncryptedStateStore): a key header followed by sealed entries.
	StateFileEncryptedJournal StateFileFormat = "encrypted-journal"
)

// DetectStateFileFormat reports which of prism's state formats the file at
// path holds, without needing a key. A file that is none of them is an
// error, so an operator pointing a command at the wrong file finds out
// before anything is written to it.
func DetectStateFileFormat(path string) (StateFileFormat, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return StateFileMissing, nil
	}
	if err != nil {
		return "", fmt.Errorf("reading state file %q: %w", path, err)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return StateFileMissing, nil
	}
	first := trimmed
	if i := bytes.IndexByte(trimmed, '\n'); i >= 0 {
		first = bytes.TrimSpace(trimmed[:i])
	}
	var head struct {
		Version int             `json:"version"`
		Alg     string          `json:"alg"`
		Key     json.RawMessage `json:"key"`
		Cursor  *string         `json:"cursor"`
	}
	if err := json.Unmarshal(first, &head); err == nil && head.Alg != "" {
		return StateFileEncryptedJournal, nil
	}
	var whole struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(trimmed, &whole); err == nil &&
		(whole.Version == StateVersion || whole.Version == PartitionedStateVersion) {
		return StateFileDocument, nil
	}
	if err := json.Unmarshal(first, &head); err == nil && len(head.Key) > 0 && head.Cursor != nil {
		return StateFileJournal, nil
	}
	return "", fmt.Errorf("%q is not a prism state file, cursor journal or encrypted state file", path)
}

// StateDocument is the whole content of a state file: every stream it holds.
type StateDocument struct {
	// Partitioned reports a shared (version 2) file. A single-stream
	// (version 1) file holds its one State under LegacyStreamID.
	Partitioned bool
	// Streams maps stream ID to that stream's saved state.
	Streams map[string]State
}

// StreamIDs returns the document's stream IDs, sorted.
func (d StateDocument) StreamIDs() []string {
	ids := make([]string, 0, len(d.Streams))
	for id := range d.Streams {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// ReadStateDocument reads every stream of the state file at path. A shared
// file is read under the lock its writers take, so the snapshot is never
// half way through another process's save. A missing file reads as an empty
// document.
func ReadStateDocument(path string) (StateDocument, error) {
	var doc stateDocument
	read := func() (err error) {
		doc, err = (&StateFile{path: path}).readDocument()
		return err
	}
	var err error
	if stateFileShared(path) {
		err = withStatePathLock(path, read)
	} else {
		err = read()
	}
	if err != nil {
		return StateDocument{}, err
	}
	return fromStateDocument(doc), nil
}

// UpdateStateDocument applies fn to the document in the state file at path
// and atomically writes the result, all under the lock the file's writers
// take. A running prism that saves to the same shared file in the meantime
// waits for the update rather than having its save overwritten. A document
// left with no streams removes the file.
//
// A single-stream document may hold at most one stream; it is written as a
// version 1 file. fn may switch Partitioned to change the layout.
func UpdateStateDocument(path string, fn func(*StateDocument) error) error {
	if path == "" {
		return errors.New("state file path is empty")
	}
	update := func() error {
		current, err := (&StateFile{path: path}).readDocument()
		if err != nil {
			return err
		}
		doc := fromStateDocument(current)
		if err := fn(&doc); err != nil {
			return err
		}
		return writeStateDocument(path, doc)
	}
	return withStatePathLock(path, update)
}

// stateFileShared reports whether path is, or is being used as, a shared
// state file: one that has a lock file beside it.
func stateFileShared(path string) bool {
	_, err := os.Stat(path + ".lock")
	return err == nil
}

func fromStateDocument(doc stateDocument) StateDocument {
	out := StateDocument{Partitioned: doc.partitioned, Streams: map[string]State{}}
	if doc.partitioned {
		for id, st := range doc.streams {
			out.Streams[id] = normalize(st)
		}
		return out
	}
	if doc.single.Source != "" || doc.single.PagingToken != "" || doc.single.Ledger != 0 {
		out.Streams[LegacyStreamID] = normalize(doc.single)
	}
	return out
}

// writeStateDocument encodes doc and replaces the file atomically. The
// caller holds the lock.
func writeStateDocument(path string, doc StateDocument) error {
	if len(doc.Streams) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("removing state file %q: %w", path, err)
		}
		return nil
	}
	for id, st := range doc.Streams {
		if st.Source == "" {
			return fmt.Errorf("stream %q: state must record which stream it belongs to", id)
		}
		st.Version = StateVersion
		doc.Streams[id] = st
	}
	var data []byte
	var err error
	if doc.Partitioned {
		for id := range doc.Streams {
			if err := ValidateStreamID(id); err != nil {
				return err
			}
		}
		data, err = json.Marshal(partitionedState{Version: PartitionedStateVersion, Streams: doc.Streams})
	} else {
		if len(doc.Streams) > 1 {
			return fmt.Errorf("a single-stream state file cannot hold %d streams", len(doc.Streams))
		}
		for _, st := range doc.Streams {
			data, err = json.Marshal(st)
		}
	}
	if err != nil {
		return fmt.Errorf("encoding stream state: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating state directory: %w", err)
	}
	return (&StateFile{path: path}).writeAtomic(data, ".update-*")
}

// JournalStore is a cursor journal that can be read and replaced as a
// whole, which is what exporting, importing, resetting and re-encrypting
// one needs. FileMetadataStore, EncryptedStateStore and the Redis metadata
// store implement it.
type JournalStore interface {
	MetadataStore
	// All returns every checkpoint, for every key, oldest first.
	All(ctx context.Context) ([]CursorMetadata, error)
	// Replace atomically replaces the whole journal with entries.
	Replace(ctx context.Context, entries []CursorMetadata) error
}

var (
	_ JournalStore = (*FileMetadataStore)(nil)
	_ JournalStore = (*EncryptedStateStore)(nil)
)

// JournalScan is a plaintext journal as read back for verification.
type JournalScan struct {
	// Entries are the checkpoints that parsed, oldest first.
	Entries []CursorMetadata
	// Malformed lists the 1-based line numbers that did not parse: usually
	// a line a crash cut short.
	Malformed []int
}

// Scan reads the whole journal, reporting lines that do not parse instead
// of failing on them. A missing file scans as empty.
func (s *FileMetadataStore) Scan(ctx context.Context) (JournalScan, error) {
	if err := ctx.Err(); err != nil {
		return JournalScan{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var scan JournalScan
	err := s.withProcessLock(func() error {
		f, err := os.Open(s.path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("opening cursor metadata file %s: %w", s.path, err)
		}
		defer func() { _ = f.Close() }()
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 0, bufio.MaxScanTokenSize), maxMetadataLine)
		for number := 1; scanner.Scan(); number++ {
			line := bytes.TrimSpace(scanner.Bytes())
			if len(line) == 0 {
				continue
			}
			meta, ok := decodeMetadata(line)
			if !ok {
				scan.Malformed = append(scan.Malformed, number)
				continue
			}
			scan.Entries = append(scan.Entries, meta)
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("reading cursor metadata file %s: %w", s.path, err)
		}
		return nil
	})
	return scan, err
}

// All implements JournalStore. Lines that do not parse are skipped, as the
// pruner skips them; use Scan to see them.
func (s *FileMetadataStore) All(ctx context.Context) ([]CursorMetadata, error) {
	scan, err := s.Scan(ctx)
	return scan.Entries, err
}

// Replace implements JournalStore: the file is rewritten through a
// temporary file and a rename, under the same locks as Append and Prune. An
// empty journal removes the file.
func (s *FileMetadataStore) Replace(ctx context.Context, entries []CursorMetadata) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, meta := range entries {
		line, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("encoding cursor metadata: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withProcessLock(func() error {
		return replaceFileAtomic(s.path, buf.Bytes(), ".import-*")
	})
}

// All implements JournalStore. It decrypts every entry, so a tampered
// journal or the wrong key is reported as ErrStateAuthentication.
func (s *EncryptedStateStore) All(ctx context.Context) ([]CursorMetadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureKey(ctx); err != nil {
		return nil, err
	}
	entries, err := s.readEntries()
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]CursorMetadata, len(entries))
	for i, entry := range entries {
		out[i] = entry.meta
	}
	return out, nil
}

// Replace implements JournalStore: every entry is sealed afresh under the
// file's key and the file is replaced atomically.
func (s *EncryptedStateStore) Replace(ctx context.Context, entries []CursorMetadata) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureKey(ctx); err != nil {
		return err
	}
	return s.writeSealed(entries)
}

// Rekey re-encrypts the journal under the key next resolves: every entry is
// decrypted with the current key and sealed again with a new one, and the
// file, header included, is replaced atomically. Until the rename nothing
// changes, so an interrupted rekey leaves the file readable with the old key.
//
// It returns how many entries were re-encrypted. The store keeps using the
// new key afterwards.
func (s *EncryptedStateStore) Rekey(ctx context.Context, next KeySource) (int, error) {
	if next == nil {
		return 0, errors.New("encrypted state: a new key source is required")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureKey(ctx); err != nil {
		return 0, err
	}
	entries, err := s.readEntries()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	metas := make([]CursorMetadata, len(entries))
	for i, entry := range entries {
		metas[i] = entry.meta
	}

	key, desc, err := next.Resolve(ctx)
	if err != nil {
		return 0, err
	}
	if len(key) != 32 {
		return 0, fmt.Errorf("encrypted state: the new key is %d bytes, want 32", len(key))
	}
	oldKey, oldDesc := s.key, s.desc
	s.key, s.desc, s.source = key, desc, next
	if err := s.writeSealed(metas); err != nil {
		s.key, s.desc = oldKey, oldDesc
		return 0, err
	}
	return len(metas), nil
}

// EncryptJournal converts the plaintext journal at path into an encrypted
// one under the key source resolves, in place and atomically. It returns how
// many entries were encrypted.
func EncryptJournal(ctx context.Context, path string, source KeySource) (int, error) {
	plain, err := NewFileMetadataStore(path)
	if err != nil {
		return 0, err
	}
	entries, err := plain.All(ctx)
	if err != nil {
		return 0, err
	}
	enc, err := NewEncryptedStateStore(path, source)
	if err != nil {
		return 0, err
	}
	key, desc, err := source.Resolve(ctx)
	if err != nil {
		return 0, err
	}
	if len(key) != 32 {
		return 0, fmt.Errorf("encrypted state: the key is %d bytes, want 32", len(key))
	}
	enc.mu.Lock()
	defer enc.mu.Unlock()
	enc.key, enc.desc, enc.initialised = key, desc, true
	if err := enc.writeSealed(entries); err != nil {
		return 0, err
	}
	return len(entries), nil
}

// writeSealed replaces the file with the header for the store's current key
// and entries sealed under it. The caller holds mu and the key is resolved.
func (s *EncryptedStateStore) writeSealed(entries []CursorMetadata) error {
	header, err := s.headerLine()
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	buf.Write(header)
	for i, meta := range entries {
		if meta.RecordedAt.IsZero() {
			meta.RecordedAt = time.Now().UTC()
		}
		plain, err := json.Marshal(meta)
		if err != nil {
			return fmt.Errorf("encoding cursor metadata: %w", err)
		}
		sealed, err := s.seal(plain, meta.Key, uint64(i+1))
		if err != nil {
			return err
		}
		buf.Write(sealed)
		buf.WriteByte('\n')
	}
	if err := replaceFileAtomic(s.path, buf.Bytes(), ".rekey-*"); err != nil {
		return err
	}
	s.highWater = uint64(len(entries))
	return nil
}

// replaceFileAtomic replaces path with data through a synced temporary file
// in the same directory and a rename, keeping the file's permissions (0600
// for a new file). Empty data removes the file.
func replaceFileAtomic(path string, data []byte, pattern string) error {
	if len(data) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("removing %s: %w", path, err)
		}
		return nil
	}
	mode := fs.FileMode(0o600)
	if info, err := os.Stat(path); err == nil {
		mode = info.Mode().Perm()
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+pattern)
	if err != nil {
		return fmt.Errorf("creating a temporary file next to %s: %w", path, err)
	}
	tmpName := tmp.Name()
	defer func() {
		// A no-op once the rename succeeded.
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(data); err != nil {
		return errors.Join(fmt.Errorf("writing %s: %w", tmpName, err), tmp.Close())
	}
	if err := tmp.Sync(); err != nil {
		return errors.Join(fmt.Errorf("syncing %s: %w", tmpName, err), tmp.Close())
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing %s: %w", tmpName, err)
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		return fmt.Errorf("setting permissions on %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("replacing %s: %w", path, err)
	}
	if err := syncDirForRename(filepath.Dir(path)); err != nil {
		return fmt.Errorf("syncing the directory of %s: %w", path, err)
	}
	return nil
}
