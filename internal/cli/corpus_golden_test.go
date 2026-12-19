package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

// TestRPCCorpusGolden replays real mainnet Protocol 22 and 23 responses from
// testdata/rpc and pins the NDJSON emitted by every offline stream source.
func TestRPCCorpusGolden(t *testing.T) {
	corpusDir := filepath.Join("..", "..", "testdata", "rpc")
	corpus, err := fakerpc.LoadCorpus(corpusDir)
	if err != nil {
		t.Fatalf("LoadCorpus() error = %v", err)
	}
	withFake(t, fakerpc.NewCorpusServer(corpus))

	cases := []struct {
		name string
		args []string
	}{
		{"events", []string{"events", "--from", "58760000", "--json"}},
		{"transactions", []string{"transactions", "--from", "58760000", "--json"}},
		{"storage", []string{"storage", "--from", "58760000", "--json"}},
		{"trades", []string{"trades", "--from", "58760000", "--json"}},
		{"fee-stats", []string{"fee-stats", "--from", "58760000", "--json"}},
		{"ledgers", []string{"ledgers", "--from", "58760000", "--json"}},
	}

	goldenDir := filepath.Join(corpusDir, "golden")
	update := os.Getenv("PRISM_UPDATE_GOLDEN") == "1"
	if update {
		if err := os.MkdirAll(goldenDir, 0o755); err != nil {
			t.Fatalf("creating golden directory: %v", err)
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, err := run(t, tc.args...)
			if err != nil {
				t.Fatalf("Execute(%v) error = %v\nstderr:\n%s", tc.args, err, stderr)
			}
			if len(nonEmptyLines(stdout)) == 0 {
				t.Fatalf("Execute(%v) emitted no records\nstderr:\n%s", tc.args, stderr)
			}
			goldenPath := filepath.Join(goldenDir, tc.name+".ndjson")
			if update {
				if err := os.WriteFile(goldenPath, []byte(stdout), 0o644); err != nil {
					t.Fatalf("writing golden file: %v", err)
				}
				return
			}
			want, err := os.ReadFile(goldenPath)
			if err != nil {
				t.Fatalf("reading golden file: %v (set PRISM_UPDATE_GOLDEN=1 to create it)", err)
			}
			if string(want) != stdout {
				t.Errorf("output differs from %s\n--- want ---\n%s\n--- got ---\n%s", goldenPath, firstLines(string(want), 40), firstLines(stdout, 40))
			}
		})
	}
}

func firstLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) <= n {
		return s
	}
	return strings.Join(lines[:n], "\n") + "\n... (truncated)"
}
