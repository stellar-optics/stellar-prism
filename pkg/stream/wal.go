package stream

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
)

// WALOptions configures optional behaviour of a WAL.
type WALOptions struct {
	// OnWarn, when set, receives diagnostic warnings such as truncating a
	// torn trailing record during Replay. When nil, warnings are written via
	// the standard log package.
	OnWarn func(msg string)
}

// WAL durably journals in-flight pages of records before sink delivery.
// Replay recovers any complete records left behind by a process that crashed
// before Commit, tolerating a truncated final line from a torn write.
type WAL struct {
	path   string
	mu     sync.Mutex
	file   *os.File
	buf    *bufio.Writer
	onWarn func(string)
	syncs  int64
}

// OpenWAL opens the append-only journal in dir with default options.
func OpenWAL(dir string) (*WAL, error) {
	return OpenWALWithOptions(dir, WALOptions{})
}

// OpenWALWithOptions opens the append-only journal in dir using opts.
// The journal file stays open for the lifetime of the WAL so pages can be
// written and fsynced without per-record open/close overhead.
func OpenWALWithOptions(dir string, opts WALOptions) (*WAL, error) {
	if dir == "" {
		return nil, errors.New("wal directory is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("creating wal directory: %w", err)
	}
	path := filepath.Join(dir, "pending.jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening wal file: %w", err)
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("seeking wal file: %w", err)
	}
	return &WAL{
		path:   path,
		file:   f,
		buf:    bufio.NewWriterSize(f, 64*1024),
		onWarn: opts.OnWarn,
	}, nil
}

// Append writes a single record to the open journal buffer without fsyncing.
// Call Sync or use AppendBatch to make buffered records durable on disk.
func (w *WAL) Append(r Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}
	if err := w.encodeRecordLocked(r); err != nil {
		return err
	}
	return w.buf.Flush()
}

// AppendBatch writes an entire page of records to the open journal and fsyncs
// once for the whole page.
func (w *WAL) AppendBatch(records []Record) error {
	if len(records) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}
	for _, r := range records {
		if err := w.encodeRecordLocked(r); err != nil {
			return err
		}
	}
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("flushing wal buffer: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("syncing wal: %w", err)
	}
	w.syncs++
	return nil
}

// Sync flushes buffered writes and fsyncs the journal file once.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("flushing wal buffer: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("syncing wal: %w", err)
	}
	w.syncs++
	return nil
}

// SyncCount reports how many fsync calls this WAL handle has performed.
func (w *WAL) SyncCount() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs
}

func (w *WAL) encodeRecordLocked(r Record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("encoding wal record: %w", err)
	}
	if _, err := w.buf.Write(data); err != nil {
		return fmt.Errorf("writing wal record: %w", err)
	}
	if err := w.buf.WriteByte('\n'); err != nil {
		return fmt.Errorf("writing wal newline: %w", err)
	}
	return nil
}

// Replay returns every uncommitted complete record in journal order.
//
// If the final line of the journal is truncated or undecodable (as happens
// when a process is killed mid-write), Replay logs a warning, truncates the
// partial tail, fsyncs the file, and returns all preceding complete records.
// Corruption in the middle of the journal (followed by further non-empty
// lines) returns an error.
func (w *WAL) Replay() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil, errors.New("wal is closed")
	}
	if err := w.buf.Flush(); err != nil {
		return nil, fmt.Errorf("flushing wal before replay: %w", err)
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seeking wal for replay: %w", err)
	}

	reader := bufio.NewReader(w.file)
	var records []Record
	var validOffset int64

	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, fmt.Errorf("reading wal: %w", readErr)
		}

		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			validOffset += int64(len(line))
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		var r Record
		if unmarshalErr := json.Unmarshal(trimmed, &r); unmarshalErr != nil {
			// A partial/corrupt final line is expected after a crash mid-write.
			// Check whether any non-whitespace bytes follow this line; if so,
			// the corruption is in the middle of the journal and must fail.
			if !errors.Is(readErr, io.EOF) {
				rest, restErr := io.ReadAll(reader)
				if restErr != nil {
					return nil, fmt.Errorf("reading wal remainder: %w", restErr)
				}
				if len(bytes.TrimSpace(rest)) > 0 {
					return nil, fmt.Errorf("corrupt wal record at offset %d: %w", validOffset, unmarshalErr)
				}
			}

			if truncErr := w.file.Truncate(validOffset); truncErr != nil {
				return nil, fmt.Errorf("truncating torn wal record: %w", truncErr)
			}
			if syncErr := w.file.Sync(); syncErr != nil {
				return nil, fmt.Errorf("syncing truncated wal: %w", syncErr)
			}
			w.syncs++
			w.warn(fmt.Sprintf("wal: truncated partial trailing record at offset %d: %v", validOffset, unmarshalErr))
			break
		}

		records = append(records, r)
		validOffset += int64(len(line))
		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("seeking wal after replay: %w", err)
	}
	w.buf.Reset(w.file)
	return records, nil
}

// Commit durably clears the journal after the downstream sink has flushed.
func (w *WAL) Commit() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return errors.New("wal is closed")
	}
	w.buf.Reset(w.file)
	if err := w.file.Truncate(0); err != nil {
		return fmt.Errorf("truncating wal on commit: %w", err)
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seeking wal on commit: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("syncing wal on commit: %w", err)
	}
	w.syncs++
	return nil
}

// Close flushes any buffered writes and closes the underlying journal file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	flushErr := w.buf.Flush()
	closeErr := w.file.Close()
	w.file = nil
	return errors.Join(flushErr, closeErr)
}

func (w *WAL) warn(msg string) {
	if w.onWarn != nil {
		w.onWarn(msg)
		return
	}
	log.Print(msg)
}
