package cli

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
)

// TestCLIExecHelperProcess is the command --sink-exec runs in these tests:
// this test binary, re-executed. It appends every line it reads to the file
// named after "--" and acknowledges it. It does nothing in a normal run.
func TestCLIExecHelperProcess(t *testing.T) {
	args := os.Args
	for len(args) > 0 && args[0] != "--" {
		args = args[1:]
	}
	if len(args) < 2 {
		return
	}
	f, err := os.OpenFile(args[1], os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		os.Exit(2)
	}
	in := bufio.NewReader(os.Stdin)
	for {
		line, err := in.ReadBytes('\n')
		if err != nil {
			_ = f.Close()
			os.Exit(0)
		}
		_, _ = f.Write(line)
		fmt.Println("ok")
	}
}

// execHelperArgs are the --sink-exec flags that run the helper above.
func execHelperArgs(path string) []string {
	return []string{
		"--sink-exec", os.Args[0],
		"--sink-exec-arg=-test.run=^TestCLIExecHelperProcess$",
		"--sink-exec-arg=--",
		"--sink-exec-arg=" + path,
	}
}

func TestEventsSinkExecReceivesEveryRecord(t *testing.T) {
	events := fakerpc.MakeEvents(1000, 4)
	withFake(t, fakerpc.NewServer(events, fakerpc.WithPageLimit(10)))
	path := filepath.Join(t.TempDir(), "piped.ndjson")

	args := append([]string{"events", "--from", "1000", "--json", "--sink-exec-ack"}, execHelperArgs(path)...)
	stdout, stderr, err := run(t, args...)
	if err != nil {
		t.Fatalf("Execute() error = %v\n%s", err, stderr)
	}

	ids := func(text string) []string {
		var out []string
		for _, line := range nonEmptyLines(text) {
			var rec struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				t.Fatalf("not an NDJSON record: %v\n%s", err, line)
			}
			out = append(out, rec.ID)
		}
		return out
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading what the command received: %v", err)
	}
	piped, printed := ids(string(data)), ids(stdout)
	if len(piped) != len(events) {
		t.Fatalf("the command received %d records, want %d\n%s", len(piped), len(events), data)
	}
	if !reflect.DeepEqual(piped, printed) {
		t.Errorf("the command received %v, stdout printed %v; want the same records in the same order", piped, printed)
	}
}

func TestEventsSinkExecDryRunDoesNotStartTheCommand(t *testing.T) {
	withFake(t, fakerpc.NewServer(fakerpc.MakeEvents(2100, 2), fakerpc.WithPageLimit(10)))
	path := filepath.Join(t.TempDir(), "piped.ndjson")

	args := append([]string{"events", "--from", "2100", "--dry-run"}, execHelperArgs(path)...)
	stdout, _, err := run(t, args...)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if !strings.Contains(stdout, "[ok] exec sink") {
		t.Errorf("stdout does not report the exec sink probe\n%s", stdout)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the dry run started the command: %s exists (stat error %v)", path, err)
	}
}

func TestSinkExecFlagValidation(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{name: "option without the command", args: []string{"--sink-exec-arg", "x"}, want: "--sink-exec-arg requires --sink-exec"},
		{name: "unknown restart policy", args: []string{"--sink-exec", "cat", "--sink-exec-restart", "sometimes"}, want: "invalid --sink-exec-restart"},
		{name: "zero restarts", args: []string{"--sink-exec", "cat", "--sink-exec-max-restarts", "0"}, want: "--sink-exec-restart never"},
		{name: "negative timeout", args: []string{"--sink-exec", "cat", "--sink-exec-timeout", "-1s"}, want: "--sink-exec-timeout must not be negative"},
		{name: "backoff above its cap", args: []string{"--sink-exec", "cat", "--sink-exec-backoff", "1m", "--sink-exec-max-backoff", "1s"}, want: "must not be less than"},
		{name: "a shell command line", args: []string{"--sink-exec", "prism-no-such-command -c ."}, want: "without a shell"},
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
