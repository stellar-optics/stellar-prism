package cli

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// TestEventsStateFilePersistsTheDedupWindow checks the CLI wiring: a run
// with --state-file saves the newest --dedup-window fingerprints with its
// checkpoint, bounded by --dedup-persist.
func TestEventsStateFilePersistsTheDedupWindow(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int
	}{
		{name: "default bound", args: nil, want: 4},
		{name: "explicit bound", args: []string{"--dedup-persist", "2"}, want: 2},
		{name: "disabled", args: []string{"--dedup-persist", "0"}, want: 0},
		{name: "no window", args: []string{"--dedup-window", "0"}, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events := fakerpc.MakeEvents(1000, 4)
			withFake(t, fakerpc.NewServer(events, fakerpc.WithPageLimit(10)))
			statePath := filepath.Join(t.TempDir(), "prism.state.json")

			args := append([]string{"events", "--from", "1000", "--json", "--state-file", statePath}, tc.args...)
			if _, _, err := run(t, args...); err != nil {
				t.Fatalf("Execute() error = %v", err)
			}

			st := loadOnlyStream(t, statePath)
			if len(st.DedupWindow) != tc.want {
				t.Fatalf("persisted %d fingerprints %v, want %d", len(st.DedupWindow), st.DedupWindow, tc.want)
			}
			if tc.want > 0 {
				newest := events[len(events)-1].ID
				if got := st.DedupWindow[len(st.DedupWindow)-1]; !strings.HasSuffix(got, newest) {
					t.Errorf("newest persisted fingerprint = %q, want the last delivered record %q", got, newest)
				}
			}
		})
	}
}

func TestEventsDedupPersistValidation(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "negative", args: []string{"--dedup-persist", "-1"}, want: "--dedup-persist must not be negative"},
		{name: "above the window", args: []string{"--dedup-window", "10", "--dedup-persist", "11"}, want: "must not exceed --dedup-window"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withFake(t, fakerpc.NewServer(fakerpc.MakeEvents(1000, 1)))
			_, _, err := run(t, append([]string{"events", "--from", "1000", "--json"}, tc.args...)...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Execute() error = %v, want %q", err, tc.want)
			}
		})
	}
}

// loadOnlyStream loads the single stream partition the CLI wrote.
func loadOnlyStream(t *testing.T, path string) stream.State {
	t.Helper()
	ids, _, err := stream.StateFileStreams(path)
	if err != nil {
		t.Fatalf("StateFileStreams() error = %v", err)
	}
	if len(ids) != 1 {
		t.Fatalf("state file holds streams %v, want exactly one", ids)
	}
	file, err := stream.OpenStateFileWithOptions(path, stream.StateFileOptions{StreamID: ids[0]})
	if err != nil {
		t.Fatalf("OpenStateFileWithOptions() error = %v", err)
	}
	st, err := file.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	return st
}
