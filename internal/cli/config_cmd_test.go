package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestConfigShowProvenance covers precedence display: flag beats env
// beats file beats default, each annotated with its source, and secret
// values are redacted.
func TestConfigShowProvenance(t *testing.T) {
	dir := t.TempDir()
	file := writeFile(t, dir, "config.yaml", `
page-size: 10
color: never
events:
  page-size: 20
  webhook-secret: file-secret-value
`)
	t.Setenv("PRISM_COLOR", "always")
	t.Setenv("PRISM_FOLLOW", "true")

	var stdout, stderr bytes.Buffer
	err := Execute([]string{
		"--config", file, "config", "show", "events", "--", "--page-size", "500",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("config show: %v (stderr: %s)", err, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"command: events",
		"page-size:\n    value: \"500\"\n    source: \"flag\"",
		"color:\n    value: \"always\"\n    source: \"env:PRISM_COLOR\"",
		"follow:\n    value: \"true\"\n    source: \"env:PRISM_FOLLOW\"",
		"webhook-secret:\n    value: \"" + SecretRedacted + "\"\n    source: \"file:" + file + "\"",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("config show output missing %q\n---\n%s", want, out)
		}
	}
	if strings.Contains(out, "file-secret-value") {
		t.Errorf("config show leaked a secret value\n---\n%s", out)
	}
	// A flag nobody set reports its default.
	if !strings.Contains(out, "source: \"default\"") {
		t.Errorf("config show has no default-sourced value\n---\n%s", out)
	}
}

// TestConfigShowFileSource checks the file layer wins over the default
// and names the file it came from.
func TestConfigShowFileSource(t *testing.T) {
	dir := t.TempDir()
	file := writeFile(t, dir, "config.yaml", "events:\n  page-size: 20\n")

	var stdout, stderr bytes.Buffer
	if err := Execute([]string{"--config", file, "config", "show", "events"},
		&stdout, &stderr); err != nil {
		t.Fatalf("config show: %v (stderr: %s)", err, stderr.String())
	}
	want := "page-size:\n    value: \"20\"\n    source: \"file:" + file + "\""
	if !strings.Contains(stdout.String(), want) {
		t.Errorf("config show output missing %q\n---\n%s", want, stdout.String())
	}
}

func TestConfigShowUnknownCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := Execute([]string{"config", "show", "nope"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("config show nope: err = %v, want unknown command", err)
	}
}

// TestConfigValidateUnknownKeyLine is the acceptance criterion: an
// unknown key is rejected with its line number, offline.
func TestConfigValidateUnknownKeyLine(t *testing.T) {
	dir := t.TempDir()
	file := writeFile(t, dir, "config.yaml", "color: never\nevents:\n  page-size: 20\n  bogus-key: 1\n")

	var stdout, stderr bytes.Buffer
	err := Execute([]string{"config", "validate", file}, &stdout, &stderr)
	if err == nil {
		t.Fatalf("validate accepted an unknown key; stdout: %s", stdout.String())
	}
	if !strings.Contains(err.Error(), "bogus-key") || !strings.Contains(err.Error(), ":4:") {
		t.Errorf("validate error = %v, want bogus-key with line 4", err)
	}
}

func TestConfigValidateInvalidValue(t *testing.T) {
	dir := t.TempDir()
	file := writeFile(t, dir, "config.yaml", "events:\n  page-size: not-a-number\n")

	var stdout, stderr bytes.Buffer
	err := Execute([]string{"config", "validate", file}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "page-size") {
		t.Fatalf("validate err = %v, want a page-size value error", err)
	}
}

func TestConfigValidateOK(t *testing.T) {
	dir := t.TempDir()
	file := writeFile(t, dir, "config.yaml", `
color: never
events:
  page-size: 20
  follow: true
ledgers:
  page-size: 50
`)
	var stdout, stderr bytes.Buffer
	if err := Execute([]string{"config", "validate", file}, &stdout, &stderr); err != nil {
		t.Fatalf("validate: %v (stderr: %s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "ok") {
		t.Errorf("validate stdout = %q, want ok", stdout.String())
	}
}

func TestConfigValidateMissingExplicitFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent.yaml")
	var stdout, stderr bytes.Buffer
	if err := Execute([]string{"config", "validate", missing}, &stdout, &stderr); err == nil {
		t.Fatal("validate accepted a missing explicit file")
	}
	_ = os.Stdout
}
