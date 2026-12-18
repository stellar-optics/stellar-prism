package cli

import (
	"encoding/json"
	"runtime/debug"
	"strings"
	"testing"
)

func stubBuildInfo(t *testing.T, bi *debug.BuildInfo, ok bool) {
	t.Helper()
	orig := readBuildInfo
	readBuildInfo = func() (*debug.BuildInfo, bool) { return bi, ok }
	t.Cleanup(func() { readBuildInfo = orig })
}

func sampleDebugBuildInfo() *debug.BuildInfo {
	return &debug.BuildInfo{
		Main: debug.Module{Path: "github.com/stellar-optics/stellar-prism", Version: "v0.9.9"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abcdef1234567890"},
			{Key: "vcs.time", Value: "2026-12-01T00:00:00Z"},
			{Key: "vcs.modified", Value: "true"},
		},
		Deps: []*debug.Module{
			{Path: "github.com/stellar/go-stellar-sdk", Version: "v0.7.3"},
			{Path: "github.com/stellar-optics/stellar-xdr-lens", Version: "v0.2.0"},
		},
	}
}

func TestVersionCommandShowsBuildMetadata(t *testing.T) {
	stubBuildInfo(t, sampleDebugBuildInfo(), true)
	origVersion := Version
	Version = "dev"
	t.Cleanup(func() { Version = origVersion })

	stdout, _, err := run(t, "version")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	for _, want := range []string{"v0.9.9", "abcdef1234567890", "v0.7.3", "v0.2.0", "go"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("version output = %q, want it to contain %q", stdout, want)
		}
	}
}

func TestVersionJSONHasStableKeys(t *testing.T) {
	stubBuildInfo(t, sampleDebugBuildInfo(), true)

	stdout, _, err := run(t, "version", "--json")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("version --json is not valid JSON: %v\n%s", err, stdout)
	}
	for _, key := range []string{
		"version", "commit", "commit_time", "modified", "go_version",
		"go_stellar_sdk", "stellar_xdr_lens",
	} {
		if _, ok := doc[key]; !ok {
			t.Errorf("version --json is missing key %q: %s", key, stdout)
		}
	}
}

func TestVersionLdflagsOverrideTakesPrecedence(t *testing.T) {
	stubBuildInfo(t, sampleDebugBuildInfo(), true)
	origVersion := Version
	Version = "v1.2.3"
	t.Cleanup(func() { Version = origVersion })

	stdout, _, err := run(t, "version", "--json")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	var info struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal([]byte(stdout), &info); err != nil {
		t.Fatalf("version --json is not valid JSON: %v", err)
	}
	if info.Version != "v1.2.3" {
		t.Errorf("version = %q, want the ldflags override v1.2.3", info.Version)
	}
}
