package cli

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

// rangeCloseTime is when fakerpc.MakeEvents says ledger closed.
func rangeCloseTime(ledger uint32) string {
	return time.Unix(int64(1700000000+ledger), 0).UTC().Format(time.RFC3339)
}

func ledgersBetween(from, to uint32) []uint32 {
	var out []uint32
	for l := from; l <= to; l++ {
		out = append(out, l)
	}
	return out
}

// emittedLedgers reads the ledger of every NDJSON record on stdout.
func emittedLedgers(t *testing.T, stdout string) []uint32 {
	t.Helper()
	var out []uint32
	for _, line := range nonEmptyLines(stdout) {
		var rec struct {
			Ledger uint32 `json:"ledger"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("not an NDJSON record: %v\n%s", err, line)
		}
		out = append(out, rec.Ledger)
	}
	return out
}

// TestEventsBoundedRanges covers #532 end to end: --until-ledger and
// --until-time and their --to-ledger / --until aliases, inclusive at the
// boundary, exit 0 once the range is exhausted and exit 2 (with how far it
// got) when the network has not reached the bound, on both the sequential
// stream and the parallel backfill. Events sit one per ledger in 100..109;
// --page-size matches the fake server's three-record pages, so a full page
// means "more to come" and bounds fall both inside a page and on its edge.
func TestEventsBoundedRanges(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		want       []uint32
		wantCode   int
		wantStderr string
	}{
		{name: "until-ledger inside the range", args: []string{"--until-ledger", "104"}, want: ledgersBetween(100, 104)},
		{name: "to-ledger is the same bound", args: []string{"--to-ledger", "104"}, want: ledgersBetween(100, 104)},
		{name: "bound on the first ledger", args: []string{"--to-ledger", "100"}, want: []uint32{100}},
		{name: "bound on the newest ledger exhausts the range", args: []string{"--to-ledger", "109"}, want: ledgersBetween(100, 109)},
		{
			name: "bound past the newest ledger exits 2", args: []string{"--to-ledger", "150"},
			want: ledgersBetween(100, 109), wantCode: 2,
			wantStderr: "the range is not exhausted: caught up with the network at ledger 109, before reaching --until-ledger 150",
		},
		{name: "until-time exactly at a close time", args: []string{"--until-time", rangeCloseTime(104)}, want: ledgersBetween(100, 104)},
		{name: "until is the same bound", args: []string{"--until", rangeCloseTime(104)}, want: ledgersBetween(100, 104)},
		{
			name: "until past the newest ledger exits 2", args: []string{"--until", rangeCloseTime(150)},
			want: ledgersBetween(100, 109), wantCode: 2, wantStderr: "before reaching --until-time " + rangeCloseTime(150),
		},
		{name: "a limit reached first is success", args: []string{"--to-ledger", "150", "--limit", "3"}, want: ledgersBetween(100, 102)},
		{name: "parallel backfill honours the bound", args: []string{"--to-ledger", "104", "--backfill-workers", "3"}, want: ledgersBetween(100, 104)},
		{
			name: "parallel backfill past the newest ledger exits 2", args: []string{"--to-ledger", "150", "--backfill-workers", "3"},
			want: ledgersBetween(100, 109), wantCode: 2, wantStderr: "rerun later with --from 110",
		},
		{name: "quiet keeps the exit code but not the message", args: []string{"--to-ledger", "150", "--quiet"}, want: ledgersBetween(100, 109), wantCode: 2},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 10), fakerpc.WithPageLimit(3))
			withFake(t, srv)

			args := append([]string{"events", "--from", "100", "--json", "--page-size", "3"}, tc.args...)
			stdout, stderr, err := run(t, args...)

			if code, _ := ExitCode(err); code != tc.wantCode {
				t.Fatalf("exit code %d (err %v), want %d\nstderr: %s", code, err, tc.wantCode, stderr)
			}
			if got := emittedLedgers(t, stdout); !slices.Equal(got, tc.want) {
				t.Errorf("emitted ledgers %v, want %v", got, tc.want)
			}
			if tc.wantStderr != "" && !strings.Contains(stderr, tc.wantStderr) {
				t.Errorf("stderr does not contain %q:\n%s", tc.wantStderr, stderr)
			}
			if slices.Contains(tc.args, "--quiet") && strings.Contains(stderr, "not exhausted") {
				t.Errorf("--quiet still printed the range message:\n%s", stderr)
			}
		})
	}
}

// TestEventsBoundedRangeUsageErrors pins the combinations that are refused
// before anything streams.
func TestEventsBoundedRangeUsageErrors(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "both bounds via aliases", args: []string{"--to-ledger", "104", "--until", rangeCloseTime(104)}, want: "mutually exclusive"},
		{name: "a malformed time via the alias", args: []string{"--until", "yesterday"}, want: "--until-time must be RFC3339"},
		{
			name: "a time bound on the parallel backfill",
			args: []string{"--until", rangeCloseTime(104), "--backfill-workers", "2"},
			want: "--until-time cannot be combined with --backfill-workers",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 10), fakerpc.WithPageLimit(3))
			withFake(t, srv)

			args := append([]string{"events", "--from", "100", "--json", "--page-size", "3"}, tc.args...)
			stdout, _, err := run(t, args...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want one containing %q", err, tc.want)
			}
			if code, _ := ExitCode(err); code != 1 {
				t.Errorf("exit code %d, want 1 for a usage error", code)
			}
			if strings.TrimSpace(stdout) != "" {
				t.Errorf("a refused run still emitted records:\n%s", stdout)
			}
		})
	}
}
