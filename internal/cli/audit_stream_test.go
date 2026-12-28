package cli

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

type generatedAuditReader struct {
	next, total int
	pending     string
}

func (g *generatedAuditReader) Read(p []byte) (int, error) {
	if g.pending == "" {
		if g.next >= g.total {
			return 0, io.EOF
		}
		g.next++
		g.pending = fmt.Sprintf("{\"id\":\"%08d\",\"ledger\": %d,\"ok\":true}\n", g.next, 100+g.next)
	}
	n := copy(p, g.pending)
	g.pending = g.pending[n:]
	return n, nil
}

func TestAuditStreamsGeneratedInput(t *testing.T) {
	var out, errOut bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetErr(&errOut)
	reader := &generatedAuditReader{total: 20000}
	if err := auditStream(reader, &out, cmd); err != nil {
		t.Fatalf("auditStream error = %v", err)
	}
	if !strings.Contains(out.String(), "stream is clean") {
		t.Fatalf("output = %q, want clean result", out.String())
	}
}

func TestAuditOpenInputStdinAndGzip(t *testing.T) {
	content := "{\"id\":\"00000001\",\"ledger\":100}\n{\"id\":\"00000002\",\"ledger\":101}\n"

	dir := t.TempDir()
	gzPath := filepath.Join(dir, "events.ndjson.gz")
	f, err := os.Create(gzPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := gzip.NewWriter(f)
	if _, err := zw.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	r, closeFn, err := openAuditInput(gzPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	closeFn()
	if err != nil || string(got) != content {
		t.Fatalf("gzip input = %q, %v; want content", got, err)
	}

	oldStdin := os.Stdin
	inFile, err := os.CreateTemp(t.TempDir(), "stdin-*")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inFile.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if _, err := inFile.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	os.Stdin = inFile
	defer func() { os.Stdin = oldStdin; _ = inFile.Close() }()
	r, closeFn, err = openAuditInput("", []string{"-"})
	if err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(r)
	closeFn()
	if err != nil || string(got) != content {
		t.Fatalf("stdin input = %q, %v; want content", got, err)
	}
}

func TestAuditRejectsOversizedLine(t *testing.T) {
	var out, errOut bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetErr(&errOut)
	line := strings.Repeat("x", maxAuditLineBytes+16) + "\n"
	err := auditStream(strings.NewReader(line), &out, cmd)
	if err == nil || !strings.Contains(err.Error(), "maximum line length") {
		t.Fatalf("auditStream error = %v, want maximum line length error", err)
	}
}
