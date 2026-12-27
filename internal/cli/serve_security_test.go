package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResolveServeAuthTokenFileMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("super-secret-token\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	g := &globalFlags{serveAuthTokenFile: path}
	if _, err := resolveServeAuthToken(g); err == nil {
		t.Fatal("world-readable token file accepted, want error")
	} else if strings.Contains(err.Error(), "super-secret-token") {
		t.Fatalf("error leaks the token: %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := resolveServeAuthToken(g)
	if err != nil {
		t.Fatal(err)
	}
	if got != "super-secret-token" {
		t.Fatalf("token = %q, want super-secret-token", got)
	}
}

func TestCheckInsecureBindTokenOverPlaintext(t *testing.T) {
	var stderr strings.Builder
	if err := checkInsecureBind(&stderr, "0.0.0.0:8080", false, true, false); err == nil {
		t.Fatal("token over plaintext non-loopback bind accepted, want refusal")
	}
	if !strings.Contains(stderr.String(), "cleartext") {
		t.Fatalf("warning %q does not explain the token travels in cleartext", stderr.String())
	}
	stderr.Reset()
	if err := checkInsecureBind(&stderr, "0.0.0.0:8080", false, true, true); err != nil {
		t.Fatalf("opted-in plaintext bind error = %v", err)
	}
	if stderr.Len() == 0 {
		t.Fatal("opted-in plaintext bind emitted no warning")
	}
	if err := checkInsecureBind(&stderr, "127.0.0.1:8080", false, true, false); err != nil {
		t.Fatalf("loopback token bind error = %v", err)
	}
	if err := checkInsecureBind(&stderr, "0.0.0.0:8080", true, true, false); err != nil {
		t.Fatalf("TLS token bind error = %v", err)
	}
}
