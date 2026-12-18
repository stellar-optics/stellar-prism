package cli

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"
)

type countingBody struct {
	io.Reader
	closed *atomic.Int32
}

func (b *countingBody) Close() error {
	b.closed.Add(1)
	return nil
}

type countingTransport struct {
	closed  atomic.Int32
	opened  atomic.Int32
	handler func(path string) (int, []byte)
}

func (tr *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	status, body := tr.handler(req.URL.Path)
	tr.opened.Add(1)
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Body:       &countingBody{Reader: bytes.NewReader(body), closed: &tr.closed},
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func gzipFramed(t *testing.T, entries ...any) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	for _, entry := range entries {
		if err := xdr.MarshalFramed(gz, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestFetchCheckpointClosesEveryBody proves no response body leaks when a
// candidate path 404s or a later file fails: every opened body is closed
// inside its own loop iteration.
func TestFetchCheckpointClosesEveryBody(t *testing.T) {
	t.Parallel()

	header := xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{LedgerSeq: 63}}
	transport := &countingTransport{handler: func(path string) (int, []byte) {
		if strings.Contains(path, "/ledger/") {
			return http.StatusOK, gzipFramed(t, header)
		}
		return http.StatusNotFound, []byte("not found")
	}}
	client := &http.Client{Transport: transport}

	_, err := fetchAndParseCheckpoint(context.Background(), client, "https://archive.example.com", 63, 0, 63)
	if err == nil {
		t.Fatal("expected error for missing transactions file")
	}
	if !strings.Contains(err.Error(), "transactions-0000003f.xdr.gz") {
		t.Fatalf("error does not name the missing file: %v", err)
	}
	if transport.opened.Load() != transport.closed.Load() {
		t.Fatalf("opened %d bodies, closed %d: leak", transport.opened.Load(), transport.closed.Load())
	}
}

// TestDecodeArchiveStreamRejectsWrongType: a history file decoded as
// ledger headers (the old LedgerCloseMeta pretence in miniature) is
// rejected with an error naming the file and expected type.
func TestDecodeArchiveStreamRejectsWrongType(t *testing.T) {
	t.Parallel()

	body := gzipFramed(t, xdr.TransactionHistoryEntry{LedgerSeq: 63})
	err := decodeArchiveStream(bytes.NewReader(body), "ledger/00/00/00/ledger-0000003f.xdr.gz", "LedgerHeaderHistoryEntry",
		func() xdr.DecoderFrom { return &xdr.LedgerHeaderHistoryEntry{} },
		func(xdr.DecoderFrom) {})
	if err == nil {
		t.Fatal("wrong-type file decoded without error")
	}
	if !strings.Contains(err.Error(), "ledger-0000003f.xdr.gz") || !strings.Contains(err.Error(), "LedgerHeaderHistoryEntry") {
		t.Fatalf("error does not name file and type: %v", err)
	}
}

type failAfterReader struct {
	data []byte
	err  error
}

func (r *failAfterReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// TestDecodeArchiveStreamIsIncremental proves entries are delivered as
// they decode rather than after reading the whole decompressed file into
// memory: the first entry is collected before the reader fails.
func TestDecodeArchiveStreamIsIncremental(t *testing.T) {
	t.Parallel()

	full := gzipFramed(t,
		xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{LedgerSeq: 60}},
		xdr.LedgerHeaderHistoryEntry{Header: xdr.LedgerHeader{LedgerSeq: 61}},
	)
	// Truncate mid-stream: decoding must surface the entries that were
	// complete before the truncation, then error.
	reader := &failAfterReader{data: full[:len(full)-8], err: io.ErrUnexpectedEOF}
	var collected []uint32
	err := decodeArchiveStream(reader, "ledger.xdr.gz", "LedgerHeaderHistoryEntry",
		func() xdr.DecoderFrom { return &xdr.LedgerHeaderHistoryEntry{} },
		func(entry xdr.DecoderFrom) {
			if e, ok := entry.(*xdr.LedgerHeaderHistoryEntry); ok {
				collected = append(collected, uint32(e.Header.LedgerSeq))
			}
		})
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("truncated stream error = %v, want a decode error", err)
	}
	if len(collected) == 0 {
		t.Fatal("no entries collected before truncation: decoder is not incremental")
	}
}
