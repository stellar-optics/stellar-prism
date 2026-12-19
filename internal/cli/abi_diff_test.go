package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

func abiFixturePath(name string) string {
	return filepath.Join("testdata", "abi", name)
}

func TestABIDiffLocalFixturesClassifiesChanges(t *testing.T) {
	withFake(t, fakerpc.NewServer(nil))

	stdout, stderr, err := run(t, "abi", "diff", abiFixturePath("old.json"), abiFixturePath("new.json"))
	if err == nil {
		t.Fatal("Execute() error = nil, want a breaking-changes exit")
	}
	code, printable := ExitCode(err)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2 (err = %v)", code, err)
	}
	if printable {
		t.Fatalf("exit code 2 should not print a duplicate error, got %q", err)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
	for _, want := range []string{
		"BREAKING function obsolete: removed",
		"BREAKING function transfer: changed",
		"COMPATIBLE function new_fn: added",
		"COMPATIBLE struct Profile.active: field_added",
		"BREAKING struct Profile.name: field_removed",
		"BREAKING struct Profile.age: field_changed",
		"COMPATIBLE enum Color.Green: variant_added",
		"BREAKING enum Color.Red: variant_removed",
		"BREAKING enum Color.Blue: variant_changed",
		"COMPATIBLE error Failure.BadInput: code_added",
		"BREAKING error Failure.NotFound: code_removed",
		"BREAKING error Failure.Timeout: code_changed",
		"COMPATIBLE event NewEvent: added",
		"BREAKING event OldEvent: removed",
		"BREAKING event Greeted: changed",
		"breaking, ",
		"compatible change(s)",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("output does not contain %q\n%s", want, stdout)
		}
	}
}

func TestABIDiffIdenticalSpecsSucceeds(t *testing.T) {
	withFake(t, fakerpc.NewServer(nil))

	oldPath := abiFixturePath("old.json")
	newPath := abiFixturePath("new.json")

	// Compare the same old fixture with a copy of itself.
	data, err := os.ReadFile(oldPath)
	if err != nil {
		t.Fatalf("reading fixture: %v", err)
	}
	same := filepath.Join(t.TempDir(), "old-copy.json")
	if err := os.WriteFile(same, data, 0o600); err != nil {
		t.Fatalf("writing copy: %v", err)
	}
	stdout, _, err := run(t, "abi", "diff", oldPath, same)
	if err != nil {
		t.Fatalf("Execute() error = %v, want nil when nothing changed", err)
	}
	if !strings.Contains(stdout, "no ABI changes") {
		t.Errorf("output = %q, want no changes", stdout)
	}

	// Comparing the differing fixtures through --json still exits 2.
	stdout, _, err = run(t, "abi", "diff", oldPath, newPath, "--json")
	if code, _ := ExitCode(err); code != 2 {
		t.Fatalf("JSON diff exit code = %d, want 2 (err = %v)", code, err)
	}
	var doc struct {
		Breaking bool `json:"breaking"`
		Changes  []struct {
			Category       string `json:"category"`
			Name           string `json:"name"`
			Action         string `json:"action"`
			Classification string `json:"classification"`
		} `json:"changes"`
	}
	if err := json.Unmarshal([]byte(stdout), &doc); err != nil {
		t.Fatalf("decoding JSON: %v\n%s", err, stdout)
	}
	if !doc.Breaking || len(doc.Changes) != 15 {
		t.Errorf("breaking=%v changes=%d, want true / 15\n%s", doc.Breaking, len(doc.Changes), stdout)
	}
}

func TestABIDiffResolvesWASMHashAndContractID(t *testing.T) {
	oldEntries := loadABIFixture(t, abiFixturePath("old.json"))
	newEntries := loadABIFixture(t, abiFixturePath("new.json"))
	oldWASM := testWasm(t, oldEntries...)
	newWASM := testWasm(t, newEntries...)
	contractID := testContractID(t)
	entries, err := fakerpc.ContractWasmEntries(contractID, newWASM)
	if err != nil {
		t.Fatalf("building new contract WASM entries: %v", err)
	}
	raw := make([]byte, 32)
	raw[0] = 0x43
	oldContractID, err := strkey.Encode(strkey.VersionByteContract, raw)
	if err != nil {
		t.Fatalf("encoding old contract ID: %v", err)
	}
	oldWASMEntries, err := fakerpc.ContractWasmEntries(oldContractID, oldWASM)
	if err != nil {
		t.Fatalf("building old contract WASM entries: %v", err)
	}
	for k, v := range oldWASMEntries {
		entries[k] = v
	}
	srv := fakerpc.NewServer(nil)
	srv.SetLedgerEntries(entries)
	withFake(t, srv)

	newHash := sha256.Sum256(newWASM)
	oldHash := sha256.Sum256(oldWASM)

	// Old side by WASM hash, new side by contract ID.
	stdout, _, err := run(t, "abi", "diff", hex.EncodeToString(oldHash[:]), contractID)
	if code, _ := ExitCode(err); code != 2 {
		t.Fatalf("hash vs contract exit code = %d, want 2 (err = %v, stdout = %s)", code, err, stdout)
	}
	if !strings.Contains(stdout, "BREAKING function obsolete: removed") {
		t.Errorf("output does not include the breaking function removal\n%s", stdout)
	}

	// Both sides by WASM hash.
	_, _, err = run(t, "abi", "diff", hex.EncodeToString(oldHash[:]), hex.EncodeToString(newHash[:]))
	if code, _ := ExitCode(err); code != 2 {
		t.Fatalf("hash vs hash exit code = %d, want 2 (err = %v)", code, err)
	}
}

func loadABIFixture(t *testing.T, path string) []xdr.ScSpecEntry {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var entries []xdr.ScSpecEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatalf("decoding %s: %v", path, err)
	}
	return entries
}
