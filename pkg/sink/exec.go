package sink

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// ExecRestartPolicy says when an ExecSink starts its command again after the
// command exits or is stopped.
type ExecRestartPolicy string

const (
	// ExecRestartNever stops the stream with an error the first time the
	// command exits or stalls.
	ExecRestartNever ExecRestartPolicy = "never"
	// ExecRestartOnFailure restarts the command after a non-zero exit, a
	// signal, a broken pipe or a timeout. A command that exits with status
	// 0 has chosen to stop, so the stream stops with it. It is the default.
	ExecRestartOnFailure ExecRestartPolicy = "on-failure"
	// ExecRestartAlways restarts the command whenever it exits, including
	// with status 0.
	ExecRestartAlways ExecRestartPolicy = "always"
)

// Defaults for ExecOptions.
const (
	// DefaultExecWriteTimeout bounds how long one record waits for the
	// command to read it, or to acknowledge it with ExecOptions.Ack.
	DefaultExecWriteTimeout = 30 * time.Second
	// DefaultExecShutdownTimeout is how long Close waits for the command to
	// exit after its stdin is closed before killing it.
	DefaultExecShutdownTimeout = 10 * time.Second
	// DefaultExecMaxRestarts is how many consecutive restarts are tried
	// before the stream stops.
	DefaultExecMaxRestarts = 5
	// DefaultExecInitialBackoff and DefaultExecMaxBackoff bound the wait
	// before each restart, which doubles from the first to the second.
	DefaultExecInitialBackoff = 200 * time.Millisecond
	DefaultExecMaxBackoff     = 30 * time.Second
)

// execEnvAllowlist is the part of prism's own environment a command receives
// unless ExecOptions.InheritEnv is set: enough to find programs, locate a home
// and temp directory, and render text, and nothing that usually carries a
// credential.
var execEnvAllowlist = []string{
	"PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "TEMP", "TMP",
	"LANG", "LANGUAGE", "LC_ALL", "LC_CTYPE", "LC_MESSAGES", "TZ",
	// Windows needs these to start most programs at all.
	"SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT",
}

// ExecOptions configures an ExecSink.
type ExecOptions struct {
	// Command is the program to run: a path, or a name looked up in PATH.
	// It is executed directly, never through a shell, so it must name a
	// program and nothing else. Required.
	Command string
	// Args are passed to the program verbatim, one element per argument.
	// Nothing splits, globs or expands them, so a value containing spaces,
	// quotes, "$(...)" or ";" arrives exactly as written.
	Args []string
	// Env adds entries to the command's environment. A KEY=VALUE entry sets
	// the variable; a bare KEY passes that one variable through from
	// prism's own environment (when it is set), which keeps a secret off
	// the command line.
	Env []string
	// InheritEnv passes prism's whole environment to the command. By
	// default it receives only a small allowlist (PATH, HOME, locale and
	// temp-directory settings), so credentials prism was given through the
	// environment do not leak into it.
	InheritEnv bool
	// Dir is the working directory of the command. Empty uses prism's.
	Dir string
	// Decode renders XDR payloads as JSON, as --json does.
	Decode bool
	// Ack makes Emit wait until the command writes one line to its stdout
	// for the record, so a record counts as delivered only once the command
	// has processed it. Without Ack, a record is delivered once it is
	// written to the command's stdin pipe, and the records sitting in the
	// pipe buffer are lost if the command crashes.
	Ack bool
	// WriteTimeout bounds how long one record waits for the command to read
	// it (and, with Ack, to acknowledge it). A command that exceeds it is
	// treated as stuck: it is killed and the restart policy applies. Zero
	// uses DefaultExecWriteTimeout; a negative value waits indefinitely,
	// which is pure backpressure.
	WriteTimeout time.Duration
	// ShutdownTimeout is how long Close waits for the command to exit after
	// closing its stdin before killing it. Zero uses
	// DefaultExecShutdownTimeout.
	ShutdownTimeout time.Duration
	// Restart is the restart policy. Empty uses ExecRestartOnFailure.
	Restart ExecRestartPolicy
	// MaxRestarts caps consecutive restarts without a successful delivery
	// in between. Zero uses DefaultExecMaxRestarts; a negative value
	// restarts without limit.
	MaxRestarts int
	// InitialBackoff and MaxBackoff bound the wait before each restart.
	// Zero uses the defaults.
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	// Stderr receives the command's stderr, and its stdout too when Ack is
	// off. Nil uses os.Stderr. The command's output never reaches prism's
	// stdout, where it would corrupt the record stream.
	Stderr io.Writer
	// OnRestart, when set, is called before each restart with the attempt
	// number (from 1) and the failure that caused it.
	OnRestart func(attempt int, cause error)
	// Sleep is injectable for tests. Defaults to time.Sleep.
	Sleep func(time.Duration)
}

// ExecSink pipes records to an external command as NDJSON over its stdin,
// one record per line, in the same format as --json.
//
// The command is started by NewExecSink and runs for the life of the sink.
// Writes go straight to the pipe, so a command that reads slowly slows the
// stream down instead of making prism buffer: the pipe is the only buffer,
// and Emit blocks while it is full. WriteTimeout bounds that wait.
//
// When the command exits, stalls or breaks the pipe, the restart policy
// decides whether it is started again (after a growing backoff) or whether
// the stream stops with an error. The record being written when it failed is
// written again to the new process, so a restart re-delivers rather than
// skips.
//
// The command is executed directly with os/exec. No shell is involved, so
// arguments are never split, globbed or expanded. See docs/sinks/exec.md
// for the security notes.
//
// ExecSink is safe for concurrent use.
type ExecSink struct {
	opts      ExecOptions
	path      string
	env       []string
	stderr    io.Writer
	lifecycle closeOnce

	mu       sync.Mutex
	proc     *execProcess
	restarts int // consecutive restarts since the last successful delivery
}

var (
	_ stream.Sink                  = (*ExecSink)(nil)
	_ stream.ImmediateCheckpointer = (*ExecSink)(nil)
	_ io.Closer                    = (*ExecSink)(nil)
)

// NewExecSink validates opts, resolves the command and starts it.
//
// A command that cannot be found or started is reported here, before any
// record is fetched, rather than on the first Emit.
func NewExecSink(opts ExecOptions) (*ExecSink, error) {
	if err := validateExecOptions(&opts); err != nil {
		return nil, err
	}
	path, err := ResolveExecCommand(opts.Command)
	if err != nil {
		return nil, err
	}
	s := &ExecSink{opts: opts, path: path, env: execEnvironment(opts), stderr: opts.Stderr}
	if s.stderr == nil {
		s.stderr = os.Stderr
	}
	proc, err := s.start()
	if err != nil {
		return nil, err
	}
	s.proc = proc
	return s, nil
}

// ResolveExecCommand finds the program an ExecSink would run for command,
// without starting it: a path is used as given, and a bare name is looked
// up in PATH (never in the current directory). The dry run uses it to check
// the configuration without side effects.
func ResolveExecCommand(command string) (string, error) {
	path, err := exec.LookPath(command)
	if err != nil {
		if strings.ContainsAny(command, " \t") {
			return "", fmt.Errorf("exec: command %q not found: the command runs without a shell, so pass its arguments separately (--sink-exec-arg): %w", command, err)
		}
		return "", fmt.Errorf("exec: command %q not found: %w", command, err)
	}
	return path, nil
}

func validateExecOptions(opts *ExecOptions) error {
	if strings.TrimSpace(opts.Command) == "" {
		return errors.New("exec: a command is required")
	}
	if strings.ContainsRune(opts.Command, 0) {
		return errors.New("exec: the command contains a NUL byte")
	}
	for i, arg := range opts.Args {
		if strings.ContainsRune(arg, 0) {
			return fmt.Errorf("exec: argument %d contains a NUL byte", i+1)
		}
	}
	for _, kv := range opts.Env {
		key, _, _ := strings.Cut(kv, "=")
		if key == "" || strings.ContainsRune(kv, 0) {
			return fmt.Errorf("exec: environment entry %q is not KEY=VALUE or KEY", kv)
		}
	}
	switch opts.Restart {
	case "":
		opts.Restart = ExecRestartOnFailure
	case ExecRestartNever, ExecRestartOnFailure, ExecRestartAlways:
	default:
		return fmt.Errorf(`exec: invalid restart policy %q: want "never", "on-failure" or "always"`, opts.Restart)
	}
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = DefaultExecWriteTimeout
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = DefaultExecShutdownTimeout
	}
	if opts.MaxRestarts == 0 {
		opts.MaxRestarts = DefaultExecMaxRestarts
	}
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = DefaultExecInitialBackoff
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = DefaultExecMaxBackoff
	}
	if opts.MaxBackoff < opts.InitialBackoff {
		opts.MaxBackoff = opts.InitialBackoff
	}
	if opts.Sleep == nil {
		opts.Sleep = time.Sleep
	}
	return nil
}

// execEnvironment builds the command's environment: the allowlisted part of
// prism's own (or all of it with InheritEnv), then the explicit entries,
// which win over inherited ones of the same name. A bare KEY entry copies
// that variable from prism's environment and is skipped when it is unset.
func execEnvironment(opts ExecOptions) []string {
	var env []string
	if opts.InheritEnv {
		env = os.Environ()
	} else {
		for _, key := range execEnvAllowlist {
			if value, ok := os.LookupEnv(key); ok {
				env = append(env, key+"="+value)
			}
		}
	}
	for _, kv := range opts.Env {
		if strings.Contains(kv, "=") {
			env = append(env, kv)
			continue
		}
		if value, ok := os.LookupEnv(kv); ok {
			env = append(env, kv+"="+value)
		}
	}
	return env
}

// execProcess is one run of the command.
type execProcess struct {
	cmd   *exec.Cmd
	stdin *os.File
	acks  chan struct{} // one value per acknowledged record; nil without Ack
	done  chan struct{} // closed when the process has exited
	err   error         // the Wait result, valid once done is closed
	// killed records that prism stopped the process, so its exit is a
	// failure whatever status it reports.
	killed bool
}

// start launches one run of the command with fresh pipes.
func (s *ExecSink) start() (*execProcess, error) {
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("exec: creating the stdin pipe: %w", err)
	}
	cmd := exec.Command(s.path, s.opts.Args...)
	cmd.Env = s.env
	cmd.Dir = s.opts.Dir
	cmd.Stdin = stdinR
	cmd.Stderr = s.stderr
	// A grandchild that inherited the output pipes must not keep Wait
	// from returning once the command itself has gone.
	cmd.WaitDelay = s.opts.ShutdownTimeout

	p := &execProcess{cmd: cmd, stdin: stdinW, done: make(chan struct{})}
	var ackR, ackW *os.File
	if s.opts.Ack {
		ackR, ackW, err = os.Pipe()
		if err != nil {
			_ = stdinR.Close()
			_ = stdinW.Close()
			return nil, fmt.Errorf("exec: creating the stdout pipe: %w", err)
		}
		cmd.Stdout = ackW
		p.acks = make(chan struct{}, execAckBuffer)
	} else {
		cmd.Stdout = s.stderr
	}

	if err := cmd.Start(); err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		if ackR != nil {
			_ = ackR.Close()
			_ = ackW.Close()
		}
		return nil, fmt.Errorf("exec: starting %s: %w", s.path, err)
	}
	// The child holds its own copies; the parent's would keep the pipes
	// open after the child exits.
	_ = stdinR.Close()
	if ackW != nil {
		_ = ackW.Close()
		go p.readAcks(ackR)
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	return p, nil
}

// execAckBuffer is how many acknowledgements may arrive before Emit reads
// them. Emit waits for one per record, so more than one queued means the
// command acknowledged lines it was never sent; the surplus is dropped
// rather than left to block the reader.
const execAckBuffer = 16

// readAcks turns each line the command writes to stdout into one
// acknowledgement, until the pipe closes. It never blocks on the channel,
// so it cannot outlive the process.
func (p *execProcess) readAcks(r *os.File) {
	defer func() { _ = r.Close() }()
	reader := bufio.NewReader(r)
	for {
		_, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			// Still inside one long line: it is a single acknowledgement.
			continue
		}
		if err != nil {
			return
		}
		select {
		case p.acks <- struct{}{}:
		default:
		}
	}
}

// exited reports whether the process has exited.
func (p *execProcess) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// exitError describes how the process ended.
func (p *execProcess) exitError() error {
	if p.err != nil {
		return fmt.Errorf("command exited: %w", p.err)
	}
	return errors.New("command exited with status 0")
}

// failed reports whether the process's exit counts as a failure for the
// on-failure policy.
func (p *execProcess) failed() bool { return p.killed || p.err != nil }

// stop closes the process's stdin and, if it is still running, kills it,
// then waits for it to be gone (bounded by its WaitDelay). A process that
// had already exited keeps the status it exited with. The error reports a
// process that could not be killed.
func (p *execProcess) stop() error {
	_ = p.stdin.Close()
	if !p.exited() {
		p.killed = true
		if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return fmt.Errorf("killing the command: %w", err)
		}
	}
	<-p.done
	return nil
}

// Emit implements stream.Sink. It returns once the record is in the pipe
// (or, with Ack, once the command acknowledged it), restarting the command
// as the policy allows when it has failed.
func (s *ExecSink) Emit(r stream.Record) error {
	payload, err := MarshalRecord(r, s.opts.Decode)
	if err != nil {
		return fmt.Errorf("exec: encoding record %s: %w", r.ID, err)
	}
	line := append(append(make([]byte, 0, len(payload)+1), payload...), '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.lifecycle.checkOpen("exec"); err != nil {
		return err
	}
	for {
		if s.proc.exited() {
			if err := s.restartLocked(s.proc, s.proc.exitError()); err != nil {
				return fmt.Errorf("exec: record %s: %w", r.ID, err)
			}
			continue
		}
		err := s.deliver(s.proc, line)
		if err == nil {
			s.restarts = 0
			return nil
		}
		failed := s.proc
		if stopErr := failed.stop(); stopErr != nil {
			return fmt.Errorf("exec: record %s: %w", r.ID, errors.Join(err, stopErr))
		}
		if restartErr := s.restartLocked(failed, err); restartErr != nil {
			return fmt.Errorf("exec: record %s: %w", r.ID, restartErr)
		}
	}
}

// deliver writes one line to p and, with Ack, waits for its acknowledgement,
// both bounded by WriteTimeout.
func (s *ExecSink) deliver(p *execProcess, line []byte) error {
	var deadline time.Time
	if s.opts.WriteTimeout > 0 {
		deadline = time.Now().Add(s.opts.WriteTimeout)
		// Pipes support deadlines on the platforms prism ships for; where
		// they do not, the write simply blocks, which is backpressure.
		if err := p.stdin.SetWriteDeadline(deadline); err != nil && !errors.Is(err, os.ErrNoDeadline) {
			return fmt.Errorf("setting the write deadline: %w", err)
		}
	}
	if _, err := p.stdin.Write(line); err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return fmt.Errorf("command did not read a record within %s", s.opts.WriteTimeout)
		}
		// A broken pipe almost always means the command has exited. Its
		// status decides what the restart policy does, so wait briefly for
		// it rather than treating the exit as a kill.
		select {
		case <-p.done:
			return p.exitError()
		case <-time.After(time.Second):
		}
		return fmt.Errorf("writing to the command: %w", err)
	}
	if !s.opts.Ack {
		return nil
	}

	var timeout <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-p.acks:
		return nil
	case <-p.done:
		// The acknowledgement may have arrived just before the exit.
		select {
		case <-p.acks:
			return nil
		default:
		}
		return fmt.Errorf("%w before acknowledging the record", p.exitError())
	case <-timeout:
		return fmt.Errorf("command did not acknowledge a record within %s", s.opts.WriteTimeout)
	}
}

// restartLocked applies the restart policy to a process that failed with
// cause, and starts a new one when the policy allows. The caller holds mu.
func (s *ExecSink) restartLocked(failed *execProcess, cause error) error {
	// The failed process is finished either way; release its pipe.
	_ = failed.stdin.Close()
	switch s.opts.Restart {
	case ExecRestartNever:
		return fmt.Errorf("%w (restart policy %q)", cause, s.opts.Restart)
	case ExecRestartOnFailure:
		if !failed.failed() {
			return fmt.Errorf("command exited with status 0 before the stream ended (restart policy %q)", s.opts.Restart)
		}
	}
	if s.opts.MaxRestarts > 0 && s.restarts >= s.opts.MaxRestarts {
		return fmt.Errorf("giving up after %d restarts: %w", s.restarts, cause)
	}
	s.restarts++
	if s.opts.OnRestart != nil {
		s.opts.OnRestart(s.restarts, cause)
	}
	s.opts.Sleep(backoffDelay(s.opts.InitialBackoff, s.opts.MaxBackoff, s.restarts, 0))
	proc, err := s.start()
	if err != nil {
		return err
	}
	s.proc = proc
	return nil
}

// Flush implements stream.Sink. Records are written to the pipe as they are
// emitted, so there is nothing buffered in prism to release.
func (s *ExecSink) Flush() error { return nil }

// ImmediateCheckpoint implements stream.ImmediateCheckpointer: with Ack, a
// record Emit returned for has been processed by the command, so the stream
// position can be saved without waiting for a flush.
func (s *ExecSink) ImmediateCheckpoint() bool { return s.opts.Ack }

// Close closes the command's stdin, so it sees end of input, and waits up to
// ShutdownTimeout for it to exit before killing it. It reports a non-zero
// exit, and a command that had to be killed. A second Close is a no-op.
func (s *ExecSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.lifecycle.markClosed() {
		return nil
	}
	p := s.proc
	if p.exited() {
		_ = p.stdin.Close()
		if p.err != nil && !p.killed {
			return fmt.Errorf("exec: %w", p.exitError())
		}
		return nil
	}
	_ = p.stdin.Close()
	timer := time.NewTimer(s.opts.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-p.done:
		if p.err != nil {
			return fmt.Errorf("exec: %w", p.exitError())
		}
		return nil
	case <-timer.C:
		return errors.Join(
			fmt.Errorf("exec: command did not exit within %s of end of input and was killed", s.opts.ShutdownTimeout),
			p.stop())
	}
}

// Restarts reports how many times the command has been restarted since the
// last record it accepted.
func (s *ExecSink) Restarts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restarts
}
