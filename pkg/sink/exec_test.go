package sink_test

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
	"github.com/stellar-optics/stellar-prism/pkg/streamtest"
)

// The exec sink's tests run this test binary itself as the external
// command, so they need no shell, no tool on PATH and no network:
//
//	<test binary> -test.run=^TestExecHelperProcess$ -- <mode> <args...>
//
// TestExecHelperProcess does nothing in a normal run.
func TestExecHelperProcess(t *testing.T) {
	args := os.Args
	for len(args) > 0 && args[0] != "--" {
		args = args[1:]
	}
	if len(args) < 2 {
		return
	}
	os.Exit(runExecHelper(args[1], args[2:]))
}

// runExecHelper is the child side of the tests. Every mode that records
// lines appends each one to its file in a single write, so several
// processes (restarts) can share the file.
func runExecHelper(mode string, args []string) int {
	in := bufio.NewReader(os.Stdin)
	appendLine := func(path string, line []byte) {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			os.Exit(90)
		}
		_, _ = f.Write(line)
		_ = f.Close()
	}
	readLine := func() ([]byte, bool) {
		line, err := in.ReadBytes('\n')
		return line, err == nil
	}
	switch mode {
	case "ack-file": // FILE: record and acknowledge every line
		for {
			line, ok := readLine()
			if !ok {
				return 0
			}
			appendLine(args[0], line)
			fmt.Println("ok")
		}
	case "crash-once": // FILE: like ack-file, but the first process to
		// see a second line crashes instead of processing it
		marker := args[0] + ".crashed"
		for n := 1; ; n++ {
			line, ok := readLine()
			if !ok {
				return 0
			}
			if n == 2 {
				if _, err := os.Stat(marker); err != nil {
					appendLine(marker, []byte("x\n"))
					return 1
				}
			}
			appendLine(args[0], line)
			fmt.Println("ok")
		}
	case "crash": // exit 1 on the first line
		readLine()
		return 1
	case "exit0-after-one": // FILE: process one line, then exit 0
		line, ok := readLine()
		if ok {
			appendLine(args[0], line)
			fmt.Println("ok")
		}
		return 0
	case "never-ack": // read lines, acknowledge none
		for {
			if _, ok := readLine(); !ok {
				return 0
			}
		}
	case "no-read": // never read stdin
		time.Sleep(time.Hour)
		return 0
	case "late-reader": // DELAY FILE: wait, then record every line
		delay, _ := time.ParseDuration(args[0])
		time.Sleep(delay)
		for {
			line, ok := readLine()
			if !ok {
				return 0
			}
			appendLine(args[1], line)
		}
	case "exit-status": // CODE: drain stdin, then exit with CODE
		_, _ = io.Copy(io.Discard, in)
		code, _ := strconv.Atoi(args[0])
		return code
	case "ignore-eof": // drain stdin, then hang
		_, _ = io.Copy(io.Discard, in)
		time.Sleep(time.Hour)
		return 0
	case "dump-args": // FILE ARGS...: record the arguments, then drain
		data, _ := json.Marshal(args[1:])
		appendLine(args[0], append(data, '\n'))
		_, _ = io.Copy(io.Discard, in)
		return 0
	case "dump-env": // FILE: record the environment, then drain
		appendLine(args[0], []byte(strings.Join(os.Environ(), "\n")+"\n"))
		_, _ = io.Copy(io.Discard, in)
		return 0
	default:
		return 99
	}
}

// helperOptions returns options that run the helper in mode.
func helperOptions(mode string, args ...string) sink.ExecOptions {
	return sink.ExecOptions{
		Command: os.Args[0],
		Args:    append([]string{"-test.run=^TestExecHelperProcess$", "--", mode}, args...),
		Stderr:  io.Discard,
	}
}

func newExecSink(t testing.TB, opts sink.ExecOptions) *sink.ExecSink {
	t.Helper()
	s, err := sink.NewExecSink(opts)
	if err != nil {
		t.Fatalf("NewExecSink() error = %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// fileLines returns the non-empty lines of path; a missing file has none.
func fileLines(t testing.TB, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

// recordIDs extracts the "id" of each NDJSON line.
func recordIDs(t testing.TB, lines []string) []string {
	t.Helper()
	ids := make([]string, len(lines))
	for i, line := range lines {
		var rec struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("line %d is not an NDJSON record: %v\n%s", i, err, line)
		}
		ids[i] = rec.ID
	}
	return ids
}

func execRecord(i int) stream.Record {
	return stream.Record{
		ID:       fmt.Sprintf("%019d-%010d", uint64(100+i)<<32, i),
		Sequence: uint32(100 + i),
		Kind:     stream.KindEvent,
		Time:     time.Unix(1700000000, 0).UTC(),
		Event:    &stream.Event{ContractID: "C1", Type: "contract", TopicXDR: []string{"AAAAAwAAAAc="}, ValueXDR: "AAAAAwAAAAc="},
	}
}

// execHarness runs the exec sink against the acknowledging helper, whose
// file is the observable destination. It is listed in TestSinkConformance.
func execHarness(t testing.TB) streamtest.SinkHarness {
	path := filepath.Join(t.TempDir(), "records.ndjson")
	opts := helperOptions("ack-file", path)
	opts.Ack = true
	s := newExecSink(t, opts)
	return streamtest.SinkHarness{
		Sink:           s,
		Delivered:      func() int { return len(fileLines(t, path)) },
		ConcurrentEmit: true,
	}
}

func TestExecSinkDeliversNDJSONLines(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "records.ndjson")
	opts := helperOptions("ack-file", path)
	opts.Ack = true
	s := newExecSink(t, opts)
	for i := range 3 {
		if err := s.Emit(execRecord(i)); err != nil {
			t.Fatalf("Emit(%d) error = %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	want := []string{execRecord(0).ID, execRecord(1).ID, execRecord(2).ID}
	if got := recordIDs(t, fileLines(t, path)); !reflect.DeepEqual(got, want) {
		t.Errorf("the command received %v, want %v in order", got, want)
	}
	if !s.ImmediateCheckpoint() {
		t.Error("ImmediateCheckpoint() = false with Ack, want true")
	}
}

// TestExecSinkPassesArgumentsVerbatim is the "no shell" guarantee: shell
// syntax in an argument reaches the command as plain text and runs nothing.
func TestExecSinkPassesArgumentsVerbatim(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "args.json")
	hostile := []string{
		"two words", `"quoted"`, "$(touch PWNED)", "`touch PWNED`",
		"; touch PWNED", "| touch PWNED", "*", "$HOME", "", "a\nb",
	}
	opts := helperOptions("dump-args", append([]string{path}, hostile...)...)
	opts.Dir = dir
	s := newExecSink(t, opts)
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	lines := fileLines(t, path)
	if len(lines) != 1 {
		t.Fatalf("args file holds %d lines, want 1", len(lines))
	}
	var got []string
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("decoding args: %v", err)
	}
	if !reflect.DeepEqual(got, hostile) {
		t.Errorf("the command received %q, want %q verbatim", got, hostile)
	}
	if _, err := os.Stat(filepath.Join(dir, "PWNED")); err == nil {
		t.Error("an argument was interpreted by a shell: PWNED exists")
	}
}

// TestExecSinkEnvironment checks that the command does not inherit prism's
// environment, and its credentials, unless asked to.
func TestExecSinkEnvironment(t *testing.T) {
	t.Setenv("PRISM_EXEC_TEST_SECRET", "s3cr3t")
	t.Setenv("PRISM_EXEC_TEST_PASSED", "chosen")

	tests := []struct {
		name       string
		inherit    bool
		wantSecret bool
	}{
		{name: "allowlist by default", inherit: false, wantSecret: false},
		{name: "inherit on request", inherit: true, wantSecret: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "env.txt")
			opts := helperOptions("dump-env", path)
			opts.InheritEnv = tc.inherit
			opts.Env = []string{"PRISM_EXEC_EXTRA=bar", "PRISM_EXEC_TEST_PASSED", "PRISM_EXEC_TEST_UNSET"}
			s := newExecSink(t, opts)
			if err := s.Close(); err != nil {
				t.Fatalf("Close() error = %v", err)
			}
			env := fileLines(t, path)
			has := func(entry string) bool {
				for _, e := range env {
					if e == entry {
						return true
					}
				}
				return false
			}
			if !has("PRISM_EXEC_EXTRA=bar") {
				t.Error("the explicit Env entry is missing")
			}
			// A bare KEY passes that one variable through, and an unset
			// one is left out rather than set empty.
			if !has("PRISM_EXEC_TEST_PASSED=chosen") {
				t.Error("the bare KEY entry was not passed through from prism's environment")
			}
			for _, e := range env {
				if strings.HasPrefix(e, "PRISM_EXEC_TEST_UNSET") {
					t.Errorf("an unset bare KEY produced %q, want it left out", e)
				}
			}
			if got := has("PRISM_EXEC_TEST_SECRET=s3cr3t"); got != tc.wantSecret {
				t.Errorf("secret present = %v, want %v", got, tc.wantSecret)
			}
			if path, ok := os.LookupEnv("PATH"); ok && !has("PATH="+path) {
				t.Error("PATH was not passed through")
			}
		})
	}
}

func TestExecSinkRestartsAfterACrash(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "records.ndjson")
	opts := helperOptions("crash-once", path)
	opts.Ack = true
	opts.InitialBackoff = 10 * time.Millisecond
	var (
		mu     sync.Mutex
		sleeps []time.Duration
		causes []string
	)
	opts.Sleep = func(d time.Duration) { mu.Lock(); sleeps = append(sleeps, d); mu.Unlock() }
	opts.OnRestart = func(_ int, cause error) { mu.Lock(); causes = append(causes, cause.Error()); mu.Unlock() }
	s := newExecSink(t, opts)

	for i := range 3 {
		if err := s.Emit(execRecord(i)); err != nil {
			t.Fatalf("Emit(%d) error = %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// The record the first process crashed on is delivered again to the
	// second: a restart re-delivers, it never skips.
	want := []string{execRecord(0).ID, execRecord(1).ID, execRecord(2).ID}
	if got := recordIDs(t, fileLines(t, path)); !reflect.DeepEqual(got, want) {
		t.Errorf("delivered %v, want %v exactly once each", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(causes) != 1 || !strings.Contains(causes[0], "exit status 1") {
		t.Errorf("restart causes = %q, want one crash with exit status 1", causes)
	}
	if !reflect.DeepEqual(sleeps, []time.Duration{10 * time.Millisecond}) {
		t.Errorf("backoff sleeps = %v, want [10ms]", sleeps)
	}
}

func TestExecSinkRestartPolicies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		mode     string
		policy   sink.ExecRestartPolicy
		wantErr  string
		restarts int
	}{
		{name: "never stops on a crash", mode: "crash-once", policy: sink.ExecRestartNever, wantErr: "exit status 1"},
		{name: "on-failure restarts a crash", mode: "crash-once", policy: sink.ExecRestartOnFailure, restarts: 1},
		{name: "on-failure stops on a clean exit", mode: "exit0-after-one", policy: sink.ExecRestartOnFailure, wantErr: "status 0 before the stream ended"},
		{name: "always restarts a clean exit", mode: "exit0-after-one", policy: sink.ExecRestartAlways, restarts: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "records.ndjson")
			opts := helperOptions(tc.mode, path)
			opts.Ack = true
			opts.Restart = tc.policy
			opts.Sleep = func(time.Duration) {}
			restarts := 0
			opts.OnRestart = func(int, error) { restarts++ }
			s := newExecSink(t, opts)

			if err := s.Emit(execRecord(0)); err != nil {
				t.Fatalf("Emit(0) error = %v", err)
			}
			err := s.Emit(execRecord(1))
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("Emit(1) error = %v, want a restart and delivery", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("Emit(1) error = %v, want %q", err, tc.wantErr)
			}
			if restarts != tc.restarts {
				t.Errorf("restarts = %d, want %d", restarts, tc.restarts)
			}
		})
	}
}

func TestExecSinkGivesUpAfterMaxRestarts(t *testing.T) {
	t.Parallel()

	opts := helperOptions("crash")
	opts.Ack = true
	opts.MaxRestarts = 3
	opts.InitialBackoff = 10 * time.Millisecond
	opts.MaxBackoff = 25 * time.Millisecond
	var sleeps []time.Duration
	opts.Sleep = func(d time.Duration) { sleeps = append(sleeps, d) }
	s := newExecSink(t, opts)

	err := s.Emit(execRecord(0))
	if err == nil || !strings.Contains(err.Error(), "giving up after 3 restarts") {
		t.Fatalf("Emit() error = %v, want it to give up after 3 restarts", err)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 25 * time.Millisecond}
	if !reflect.DeepEqual(sleeps, want) {
		t.Errorf("backoff sleeps = %v, want %v (doubling, capped)", sleeps, want)
	}
}

// TestExecSinkTimesOutAStuckCommand bounds how long a stalled command can
// hold the stream: past WriteTimeout it is treated as failed.
func TestExecSinkTimesOutAStuckCommand(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mode    string
		ack     bool
		record  stream.Record
		wantErr string
	}{
		{name: "no acknowledgement", mode: "never-ack", ack: true, record: execRecord(0), wantErr: "did not acknowledge a record within"},
		{name: "pipe never drained", mode: "no-read", ack: false, record: largeExecRecord(), wantErr: "did not read a record within"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !tc.ack && runtime.GOOS == "windows" {
				t.Skip("pipe write deadlines are not supported on Windows")
			}

			opts := helperOptions(tc.mode)
			opts.Ack = tc.ack
			opts.WriteTimeout = 200 * time.Millisecond
			opts.Restart = sink.ExecRestartNever
			s := newExecSink(t, opts)

			start := time.Now()
			err := s.Emit(tc.record)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Emit() error = %v, want %q", err, tc.wantErr)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Errorf("Emit() took %s, want it bounded by the 200ms timeout", elapsed)
			}
		})
	}
}

// largeExecRecord is bigger than any pipe buffer, so writing it blocks until
// the command reads.
func largeExecRecord() stream.Record {
	r := execRecord(0)
	r.Event.ValueXDR = strings.Repeat("A", 1<<20)
	return r
}

// TestExecSinkAppliesBackpressure checks that a slow reader slows Emit down
// rather than prism buffering the record: Emit only returns once the command
// has started draining the pipe.
func TestExecSinkAppliesBackpressure(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "records.ndjson")
	opts := helperOptions("late-reader", "400ms", path)
	opts.WriteTimeout = -1 // wait as long as it takes
	s := newExecSink(t, opts)

	start := time.Now()
	if err := s.Emit(largeExecRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Errorf("Emit() returned after %s, before the command read anything: the record was buffered instead of applying backpressure", elapsed)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := len(fileLines(t, path)); got != 1 {
		t.Errorf("the command received %d records, want 1", got)
	}
}

func TestExecSinkCloseReportsHowTheCommandEnded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		mode     []string
		shutdown time.Duration
		wantErr  string
	}{
		// The generous timeout leaves room for the helper binary to start,
		// which is slow under -race; these commands exit on their own.
		{name: "clean exit", mode: []string{"exit-status", "0"}, shutdown: 30 * time.Second},
		{name: "non-zero exit", mode: []string{"exit-status", "3"}, shutdown: 30 * time.Second, wantErr: "exit status 3"},
		{name: "ignores end of input", mode: []string{"ignore-eof"}, shutdown: 300 * time.Millisecond, wantErr: "did not exit within 300ms"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			opts := helperOptions(tc.mode[0], tc.mode[1:]...)
			opts.ShutdownTimeout = tc.shutdown
			s := newExecSink(t, opts)
			start := time.Now()
			err := s.Close()
			if tc.wantErr == "" && err != nil {
				t.Fatalf("Close() error = %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("Close() error = %v, want %q", err, tc.wantErr)
			}
			if elapsed := time.Since(start); elapsed > tc.shutdown+5*time.Second {
				t.Errorf("Close() took %s, want it bounded by the %s shutdown timeout", elapsed, tc.shutdown)
			}
			if err := s.Close(); err != nil {
				t.Errorf("second Close() error = %v, want nil", err)
			}
		})
	}
}

func TestNewExecSinkValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		opts    sink.ExecOptions
		wantErr string
	}{
		{name: "no command", opts: sink.ExecOptions{}, wantErr: "a command is required"},
		{name: "NUL in an argument", opts: sink.ExecOptions{Command: os.Args[0], Args: []string{"a\x00b"}}, wantErr: "NUL"},
		{name: "malformed environment", opts: sink.ExecOptions{Command: os.Args[0], Env: []string{"=value"}}, wantErr: "not KEY=VALUE"},
		{name: "unknown restart policy", opts: sink.ExecOptions{Command: os.Args[0], Restart: "sometimes"}, wantErr: "invalid restart policy"},
		{name: "missing program", opts: sink.ExecOptions{Command: "prism-no-such-command-for-tests"}, wantErr: "not found"},
		{name: "a shell command line", opts: sink.ExecOptions{Command: "prism-no-such-command -c ."}, wantErr: "without a shell"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, err := sink.NewExecSink(tc.opts)
			if err == nil {
				_ = s.Close()
				t.Fatalf("NewExecSink() error = nil, want %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("NewExecSink() error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}
