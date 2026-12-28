// Package cli implements the prism command-line interface.
//
// Commands are thin: they resolve configuration, construct a Source and a
// Sink, and hand both to a stream.Tailer. Anything worth testing lives in
// pkg/stream or pkg/sink so it is reachable without a process or a network.
//
// Flag names deliberately mirror stellar-xdr-lens where the concept is
// shared (--json, --color), so the two tools feel like one family.
//
// Every flag can also be supplied by a PRISM_<FLAG> environment variable or
// a config file (<user config dir>/prism/config.yaml, then .prism.yaml in the
// current directory). Precedence is CLI flag > environment > config file >
// default; see config_apply.go and docs/cli/config_options.md.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"time"

	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/buildinfo"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

// Version is the build version, overridden at release time via ldflags:
//
//	go build -ldflags "-X github.com/stellar-optics/stellar-prism/internal/cli.Version=v0.1.0"
var Version = "dev"

// Commit is the git commit hash embedded at release time via ldflags.
var Commit = ""

// Date is the UTC build timestamp embedded at release time via ldflags.
var Date = ""

// readBuildInfo is the seam tests use to substitute a synthetic build info
// record, so the version command can be checked without a real binary build.
var readBuildInfo = debug.ReadBuildInfo

// currentBuildInfo returns the build metadata of the running binary. The
// Version, Commit, and Date variables set through -ldflags take precedence.
func currentBuildInfo() buildinfo.Info {
	bi, ok := readBuildInfo()
	info := buildinfo.FromDebug(bi, ok, Version)
	if Commit != "" {
		info.Commit = Commit
	}
	if Date != "" {
		info.CommitTime = Date
	}
	return info
}

// newClient constructs the RPC client used by every command.
//
// More than one URL produces an rpc.Pool, so every command gains failover
// without knowing about it. It is a variable so tests can substitute an
// in-memory fake and exercise the commands end to end without a network.
// Production code never reassigns it.
var newClient = func(urls []string, timeout time.Duration, poolOpts ...rpc.PoolOption) (rpc.Client, error) {
	return newClientWithTransport(urls, timeout, nil, poolOpts...)
}

// newClientWithTransport builds the client when a transport wrapper must be
// installed, which is how --wire-log observes every endpoint in a failover
// pool. It is separate from newClient so the ordinary test seam keeps working
// unchanged.
func newClientWithTransport(urls []string, timeout time.Duration, transport http.RoundTripper, poolOpts ...rpc.PoolOption) (rpc.Client, error) {
	if len(urls) == 1 {
		return rpc.NewWithTransport(urls[0], timeout, transport), nil
	}
	opts := make([]rpc.PoolOption, 0, len(poolOpts)+1)
	opts = append(opts, rpc.WithPoolClientFactory(func(url string) rpc.Client {
		return rpc.NewWithTransport(url, timeout, transport)
	}))
	opts = append(opts, poolOpts...)
	return rpc.NewPool(urls, opts...)
}

// client resolves the configured endpoints and builds the client every
// command shares. When custom headers or a wire log are requested, the
// corresponding HTTP transports wrap the SDK's transport so every endpoint in a
// single client or failover pool sees them.
func client(g *globalFlags, stderr io.Writer) (rpc.Client, func(), error) {
	headers, err := rpc.ResolveHeaders(g.headers)
	if err != nil {
		return nil, nil, err
	}

	wire, closeWire, err := g.openWireLog(stderr)
	if err != nil {
		return nil, nil, err
	}

	// Resolve regular URLs, and if --rpc-srv is set, expand it into the pool.
	urls := rpc.ResolveURLs(g.rpcURLs)
	if g.rpcSRVDomain != "" {
		srvURLs, err := rpc.ResolveSRV(g.rpcSRVDomain, "https")
		if err != nil {
			closeWire()
			return nil, nil, fmt.Errorf("resolving --rpc-srv %s: %w", g.rpcSRVDomain, err)
		}
		// Prepend SRV URLs before the regular ones, so they get included in the pool.
		urls = append(srvURLs, urls...)
	}
	var transport http.RoundTripper
	if wire != nil {
		transport = wire
	}
	if len(headers) > 0 {
		// Wrap the wire logger so it records (and redacts) the custom headers
		// that actually go out on the wire.
		transport = rpc.NewHeaderTransport(transport, headers)
	}

	var c rpc.Client
	var poolOpts []rpc.PoolOption
	if g.rpcMaxLag > 0 {
		poolOpts = append(poolOpts, rpc.WithPoolMaxLag(g.rpcMaxLag))
	}
	if g.rpcSRVDomain != "" {
		poolOpts = append(poolOpts, rpc.WithPoolSRVRefresh(g.rpcSRVDomain, "https", g.rpcSRVRefresh, rpc.DefaultSRVResolver))
	}
	if transport == nil {
		c, err = newClient(urls, g.timeout, poolOpts...)
	} else {
		c, err = newClientWithTransport(urls, g.timeout, transport, poolOpts...)
	}
	if err != nil {
		closeWire()
		return nil, nil, err
	}
	return c, closeWire, nil
}

// openClient resolves the configured endpoints, builds the client and returns
// the deferrable cleanup every command uses.
func openClient(g *globalFlags, stderr io.Writer) (rpc.Client, func(), error) {
	c, closeWire, err := client(g, stderr)
	if err != nil {
		return nil, nil, err
	}
	return c, func() {
		// Stop the failover probe and finish in-flight calls before the log
		// is closed, so no request can write to a closed file.
		closeClient(c, stderr)
		closeWire()
	}, nil
}

// openWireLog builds the debug logger implied by --wire-log.
//
// The returned cleanup is safe on every command path, including Ctrl-C:
// closing the logger is idempotent, and the file is synced and closed after
// the logger has finished writing. A failure is reported on stderr rather
// than replacing the command's own result.
func (g *globalFlags) openWireLog(stderr io.Writer) (*rpc.WireLogger, func(), error) {
	if g.wireLog == "" {
		return nil, func() {}, nil
	}
	if stderr == nil {
		stderr = io.Discard
	}

	var (
		w    io.Writer
		file *os.File
		err  error
	)
	if g.wireLog == "-" {
		// Serialise with the stream's other diagnostics, which may be
		// written from the pruner and the retry path at the same time.
		w = newSyncWriter(stderr)
	} else {
		file, err = os.OpenFile(g.wireLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, nil, fmt.Errorf("opening wire log %q: %w", g.wireLog, err)
		}
		w = file
	}

	logger := rpc.NewWireLogger(w, rpc.WireLogOptions{MaxBodyBytes: g.wireLogMaxBody})
	closeLog := func() {
		var errs []error
		if err := logger.Close(); err != nil {
			errs = append(errs, err)
		}
		if file != nil {
			if err := file.Sync(); err != nil {
				errs = append(errs, fmt.Errorf("syncing wire log: %w", err))
			}
			if err := file.Close(); err != nil {
				errs = append(errs, fmt.Errorf("closing wire log: %w", err))
			}
		}
		if err := errors.Join(errs...); err != nil {
			fmt.Fprintf(stderr, "prism: %v\n", err)
		}
	}
	return logger, closeLog, nil
}

// closeClient releases a client and reports a failure on stderr. Closing a
// pool stops its health probe; for a single client it simply releases HTTP
// resources, so the failure is not worth aborting an otherwise finished
// command over.
func closeClient(c rpc.Client, stderr io.Writer) {
	closer, ok := c.(io.Closer)
	if !ok {
		return
	}
	if err := closer.Close(); err != nil {
		fmt.Fprintf(stderr, "prism: closing rpc client: %v\n", err)
	}
}

// isTerminalWriter reports whether w is an interactive character device.
// Status output must never leak into a redirected command pipeline.
func isTerminalWriter(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

// globalFlags holds options shared by every subcommand.
type globalFlags struct {
	dryRun                 bool
	serveSSE               string
	serveWS                string
	serveGRPC              string
	serveReflection        string
	grpcSlowClient         string
	grpcQueueSize          int
	tlsCert                string
	tlsKey                 string
	tlsAutoReload          bool
	tlsClientCA            string
	serveAuthToken         string
	serveAuthTokenFile     string
	insecureAllowPlaintext bool
	serveMaxClients        int
	serveClientBuffer      int
	serveHistory           int
	serveAllowedOrigins    []string
	serveTokenTTL          time.Duration
	serveTokenScope        string
	serveTokenFile         string
	serveJWKSURL           string
	serveJWTIssuer         string
	serveJWTAudience       string
	serveGRPCMaxRecvBytes  int
	serveGRPCMaxSendBytes  int
	serveGRPCMaxStreams    uint32
	serveGRPCMaxConnIdle   time.Duration
	serveGRPCMaxConnAge    time.Duration
	serveGRPCKeepalive     time.Duration
	serveGRPCKeepaliveTO   time.Duration
	serveGRPCReflection    bool
	onAuthReject           func()
	onAuthClient           func(clientID, transport, outcome string)
	network                string
	skipNetworkCheck       bool
	strictProtocol         bool
	// color is one of "auto", "always" or "never", matching lens.
	color string
	// rpcURLs overrides the endpoints; empty falls back to the environment.
	// Repeating the flag builds a failover pool.
	rpcURLs []string
	// headers specifies custom HTTP headers ("Key: Value") attached to every
	// outgoing RPC request.
	headers []string
	// timeout bounds a single RPC call.
	timeout        time.Duration
	highlightRegex string
	rulesFile      string
	// rpcMaxLag is the maximum ledgers a pooled endpoint may lag behind the
	// best known head before being excluded from routing.
	rpcMaxLag uint32
	// wireLog is the debug wire-log destination; empty disables it and "-"
	// writes to stderr.
	wireLog string
	// wireLogMaxBody caps each recorded body; zero uses the library default
	// and a negative value disables body capture.
	wireLogMaxBody int64

	// configFile is an explicit path to a prism config file. When empty,
	// <user config dir>/prism/config.yaml is read and .prism.yaml in the
	// current directory is merged over it. See applyConfigSources.
	configFile string
	// pprofPort enables the runtime profiling server on 127.0.0.1 when it is
	// greater than zero.
	pprofPort   int
	metricsPort int
	// otelEndpoint is the OTLP/HTTP collector URL traces and metrics are
	// exported to. Empty disables telemetry.
	otelEndpoint string
	// otelSampleRate is the fraction of traces to keep, between 0 and 1.
	otelSampleRate float64
	// otelMetrics enables OTLP metric export when otelEndpoint is set.
	otelMetrics bool
	// otelMetricsSink publishes the stream's instruments over OpenTelemetry.
	otelMetricsSink *sink.OTelMetrics
	// telemetryShutdown flushes and stops the trace provider. It is nil when
	// tracing is disabled.
	telemetryShutdown func(context.Context) error
	// profilerFactory builds the profiler cmd/prism supplies. It is nil in
	// library tests that do not exercise profiling.
	profilerFactory ProfilerFactory
	// profiler is the running profiling server, if one was started.
	profiler Profiler

	rpcSRVDomain  string
	rpcSRVRefresh time.Duration
}

// validateWireLog checks the debug wire-log options before a command opens a
// client, so a typo fails before any RPC call is attempted.
func (g *globalFlags) validateWireLog(cmd *cobra.Command) error {
	if g.wireLogMaxBody < -1 {
		return fmt.Errorf("--wire-log-max-body must be -1, 0, or a positive number of bytes")
	}
	if g.wireLog == "" && cmd.Flags().Changed("wire-log-max-body") {
		return fmt.Errorf("--wire-log-max-body requires --wire-log")
	}
	return nil
}

// Execute builds and runs the root command, returning an error rather than
// exiting so main keeps control of the exit code.
//
// extra commands are attached to the root before execution, which lets the
// binary add commands whose implementation belongs in package main (such as
// the documentation generator) without growing this package's dependencies.
func Execute(args []string, stdout, stderr io.Writer, extra ...*cobra.Command) error {
	return ExecuteWithProfiler(args, stdout, stderr, nil, extra...)
}

// ExecuteWithProfiler is Execute with a runtime profiler factory. The binary
// passes the pprof implementation from cmd/prism; tests that only exercise
// command behaviour can leave it nil.
func ExecuteWithProfiler(args []string, stdout, stderr io.Writer, factory ProfilerFactory, extra ...*cobra.Command) (err error) {
	root, g := newRootCmdWithProfiler(stdout, stderr, factory)
	root.AddCommand(extra...)
	root.SetArgs(args)
	defer func() {
		err = errors.Join(err, g.closeProfiler())
		err = errors.Join(err, g.stopTelemetry())
	}()
	return root.Execute()
}

func newRootCmdWithProfiler(stdout, stderr io.Writer, factory ProfilerFactory) (*cobra.Command, *globalFlags) {
	// Serialise stderr once at the root. Commands may add their own wrappers
	// for a narrower scope, but the wire logger and the stream diagnostics
	// must ultimately share this lock: bytes.Buffer, which tests use, is not
	// safe for concurrent writes.
	stderr = newSyncWriter(stderr)

	g := &globalFlags{profilerFactory: factory}

	root := &cobra.Command{
		Use:   "prism",
		Short: "Tail, filter and decode live Stellar and Soroban data",
		Long: `prism streams Stellar and Soroban data from RPC and decodes it as it arrives.

It follows contract events and ledger closes the way tail -f follows a file,
reconnecting through dropped connections without losing or repeating records,
and emitting NDJSON so a stream pipes straight into jq.

XDR is decoded and rendered by stellar-xdr-lens, so values look exactly as
they do under ` + "`lens decode`" + `.

For a one-shot look at events with contract-spec-decoded parameters, the
official ` + "`stellar events`" + ` command does that better. prism is for watching.

Pass --wire-log <file> to record the raw RPC exchanges for debugging. The
Authorization header, cookies and credential-bearing query values are
redacted before anything is written.`,
		Example: `  # Follow a contract's events as they happen
  prism events --contract CBGSB... --follow

  # Pipe a live stream into jq
  prism events --contract CBGSB... --follow --json | jq -r '.value.value.U32'

  # Backfill from a ledger, then keep following
  prism events --contract CBGSB... --from 1234567 --follow

  # Record the stream cursor in PostgreSQL instead of the state file
  prism events --contract CBGSB... --follow --pg-dsn "$DATABASE_URL"

  # Archive a backfill as columnar Parquet parts
  prism transactions --from 1234567 --limit 100000 --parquet-dir ./txs

  # Explain a transaction, through the lens explain path
  prism tx 3389e9f0...`,
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			// Fill unset flags from PRISM_* variables and the config files
			// first, so everything below validates the resolved values.
			if err := applyConfigSources(cmd, defaultConfigSources(g.configFile)); err != nil {
				return err
			}
			if _, err := parseColorMode(g.color); err != nil {
				return err
			}
			if g.highlightRegex != "" {
				if _, err := CompileHighlighter(g.highlightRegex); err != nil {
					return fmt.Errorf("invalid --highlight-regex: %w", err)
				}
			}
			if _, err := rpc.ParseHeaders(g.headers); err != nil {
				return err
			}
			if err := g.validateWireLog(cmd); err != nil {
				return err
			}
			if err := g.startProfiler(stderr); err != nil {
				return err
			}
			return g.startTelemetry(cmd.Context())
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}

	root.SetOut(stdout)
	root.SetErr(stderr)

	root.PersistentFlags().StringVar(&g.color, "color", "auto",
		`when to colourise output: "auto", "always" or "never"`)
	root.PersistentFlags().StringVar(&g.highlightRegex, "highlight-regex", "",
		"highlight terminal text matching this regular expression")
	root.PersistentFlags().StringVar(&g.highlightRegex, "highlight", "",
		"alias for --highlight-regex")
	root.PersistentFlags().StringVar(&g.rulesFile, "rules", "",
		"load dynamic event alert rules from a YAML file")
	root.PersistentFlags().BoolVar(&g.dryRun, "dry-run", false,
		"validate RPC connectivity, filters and sinks, print a readiness checklist, then exit without streaming")
	root.PersistentFlags().StringArrayVar(&g.rpcURLs, "rpc-url", nil,
		"Soroban RPC endpoint; repeat for a failover pool (default $"+rpc.URLEnvVar+", else "+rpc.DefaultURL+")")
	root.PersistentFlags().StringVar(&g.rpcSRVDomain, "rpc-srv", "",
		"DNS SRV domain for RPC endpoint discovery (expanded via ResolveSRV into the pool)")
	root.PersistentFlags().DurationVar(&g.rpcSRVRefresh, "rpc-srv-refresh", 5*time.Minute,
		"interval for re-resolving --rpc-srv DNS SRV records (default 5m)")
	root.PersistentFlags().StringArrayVarP(&g.headers, "header", "H", nil,
		`custom HTTP header ("Key: Value") attached to RPC requests; repeat for multiple headers (env $`+rpc.HeadersEnvVar+`)`)
	root.PersistentFlags().DurationVar(&g.timeout, "rpc-timeout", 30*time.Second,
		"timeout for a single RPC call")
	root.PersistentFlags().Uint32Var(&g.rpcMaxLag, "rpc-max-lag", rpc.DefaultPoolMaxLag,
		"maximum ledgers a pooled RPC endpoint may lag behind the best known head before being excluded from routing")
	root.PersistentFlags().StringVar(&g.wireLog, "wire-log", "",
		`write a debug NDJSON log of RPC requests and responses to this file, with Authorization and other credential headers redacted ("-" writes to stderr)`)
	root.PersistentFlags().Int64Var(&g.wireLogMaxBody, "wire-log-max-body", 0,
		"maximum bytes of each body recorded by --wire-log (0 uses 1 MiB, -1 disables body capture)")
	root.PersistentFlags().IntVar(&g.metricsPort, "metrics-port", 0,
		"serve Prometheus metrics at /metrics on 127.0.0.1:PORT, e.g. 9090 (0 disables; --metrics-addr takes precedence)")
	root.PersistentFlags().IntVar(&g.pprofPort, "pprof-port", 0,
		"serve Go runtime profiles on http://127.0.0.1:PORT/debug/pprof/ (0 disables)")
	root.PersistentFlags().StringVar(&g.otelEndpoint, "otel-endpoint", "",
		"OTLP/HTTP collector URL for traces and metrics, for example http://localhost:4318 (empty disables telemetry)")
	root.PersistentFlags().Float64Var(&g.otelSampleRate, "otel-sample-rate", 1,
		"fraction of traces to sample, between 0 and 1")
	root.PersistentFlags().BoolVar(&g.otelMetrics, "otel-metrics", true,
		"export OpenTelemetry metrics over OTLP/HTTP alongside traces when --otel-endpoint is set")
	root.PersistentFlags().StringVar(&g.network, "network", "testnet",
		"expected Stellar network: testnet, mainnet, futurenet, or standalone")
	root.PersistentFlags().BoolVar(&g.skipNetworkCheck, "insecure-skip-network-check", false,
		"skip RPC network passphrase validation")
	root.PersistentFlags().BoolVar(&g.strictProtocol, "strict-protocol", false,
		"exit with an error before streaming if the RPC reports a protocol version newer than the supported range")
	registerFlagCompletion(root, "network", "testnet", "mainnet", "futurenet", "standalone")
	registerFlagCompletion(root, "color", string(colorAuto), string(colorAlways), string(colorNever))

	root.PersistentFlags().StringVar(&g.serveSSE, "serve-sse", "", "broadcast SSE at this listen address (/events); retains 1024 records for replay")
	root.PersistentFlags().StringVar(&g.serveSSE, "sse", "", "alias for --serve-sse")
	root.PersistentFlags().StringVar(&g.serveWS, "serve-ws", "", "broadcast WebSocket events at this listen address (/events or /ws)")
	root.PersistentFlags().StringVar(&g.serveWS, "ws", "", "alias for --serve-ws")
	root.PersistentFlags().StringVar(&g.configFile, "config", "", "explicit config file to load instead of the defaults (<user config dir>/prism/config.yaml, then .prism.yaml in the current directory); see docs/cli/config_options.md")
	root.PersistentFlags().StringVar(&g.serveGRPC, "serve-grpc", "", "serve gRPC PrismStream at this listen address")
	root.PersistentFlags().StringVar(&g.serveReflection, "serve-reflection", "", "enable gRPC server reflection for debugging with grpcurl (empty disables, or set to an address to enable)")
	root.PersistentFlags().StringVar(&g.grpcSlowClient, "grpc-slow-client", "disconnect", "policy for slow gRPC client: drop or disconnect")
	root.PersistentFlags().IntVar(&g.grpcQueueSize, "grpc-queue-size", 0, "per-subscriber buffer size (0 uses default)")
	root.PersistentFlags().StringVar(&g.tlsCert, "tls-cert", "", "path to TLS certificate file (PEM)")
	root.PersistentFlags().StringVar(&g.tlsKey, "tls-key", "", "path to TLS private key file (PEM)")
	root.PersistentFlags().BoolVar(&g.tlsAutoReload, "tls-auto-reload", false, "dynamically reload TLS certificate on file change")
	root.PersistentFlags().StringVar(&g.tlsClientCA, "tls-client-ca", "", "require and verify client certificates signed by this CA (PEM); enables mTLS")
	root.PersistentFlags().StringVar(&g.serveAuthToken, "serve-auth-token", "", "require Authorization: Bearer <token> on served SSE, WebSocket and gRPC endpoints (default $PRISM_SERVE_AUTH_TOKEN; prefer --serve-auth-token-file)")
	root.PersistentFlags().StringVar(&g.serveAuthTokenFile, "serve-auth-token-file", "", "path to a file containing the bearer token (must be mode 0600; default $PRISM_SERVE_AUTH_TOKEN_FILE)")
	root.PersistentFlags().BoolVar(&g.insecureAllowPlaintext, "insecure-allow-plaintext", false, "allow bearer-token authentication on a non-loopback plaintext listener (unsafe; prefer TLS)")
	root.PersistentFlags().IntVar(&g.serveMaxClients, "serve-max-clients", 1024, "maximum concurrent SSE/WebSocket subscribers (0 disables the cap)")
	root.PersistentFlags().IntVar(&g.serveClientBuffer, "serve-client-buffer", 64, "per-client SSE/WebSocket live queue depth")
	root.PersistentFlags().IntVar(&g.serveHistory, "serve-history", 1024, "number of recent records retained for SSE/WebSocket replay")
	root.PersistentFlags().StringSliceVar(&g.serveAllowedOrigins, "serve-allowed-origins", nil, "allowed Origin headers for served SSE and WebSocket endpoints")
	root.PersistentFlags().DurationVar(&g.serveTokenTTL, "serve-token-ttl", 15*time.Minute, "lifetime for minted browser URL tokens")
	root.PersistentFlags().StringVar(&g.serveTokenScope, "serve-token-scope", "*", "scope for minted browser URL tokens (sse, ws, or *)")
	root.PersistentFlags().StringVar(&g.serveTokenFile, "serve-token-file", "", "path to YAML/JSON multi-token file with per-client scopes and rate limits (default $PRISM_SERVE_TOKEN_FILE)")
	root.PersistentFlags().StringVar(&g.serveJWKSURL, "serve-jwks-url", "", "JWKS URL or file path for JWT bearer verification (default $PRISM_SERVE_JWKS_URL)")
	root.PersistentFlags().StringVar(&g.serveJWTIssuer, "serve-jwt-issuer", "", "expected JWT issuer (iss) claim")
	root.PersistentFlags().StringVar(&g.serveJWTAudience, "serve-jwt-audience", "", "expected JWT audience (aud) claim")
	root.PersistentFlags().IntVar(&g.serveGRPCMaxRecvBytes, "serve-grpc-max-recv-bytes", 4<<20, "maximum gRPC receive message size in bytes")
	root.PersistentFlags().IntVar(&g.serveGRPCMaxSendBytes, "serve-grpc-max-send-bytes", 16<<20, "maximum gRPC send message size in bytes")
	root.PersistentFlags().Uint32Var(&g.serveGRPCMaxStreams, "serve-grpc-max-streams", 128, "maximum concurrent gRPC streams per connection")
	root.PersistentFlags().DurationVar(&g.serveGRPCMaxConnIdle, "serve-grpc-max-conn-idle", 5*time.Minute, "maximum idle time before closing a gRPC connection")
	root.PersistentFlags().DurationVar(&g.serveGRPCMaxConnAge, "serve-grpc-max-conn-age", 30*time.Minute, "maximum age of a gRPC connection before graceful close")
	root.PersistentFlags().DurationVar(&g.serveGRPCKeepalive, "serve-grpc-keepalive-time", 2*time.Minute, "gRPC server keepalive ping interval")
	root.PersistentFlags().DurationVar(&g.serveGRPCKeepaliveTO, "serve-grpc-keepalive-timeout", 20*time.Second, "gRPC server keepalive ping acknowledgement timeout")
	root.PersistentFlags().BoolVar(&g.serveGRPCReflection, "serve-grpc-reflection", false, "enable gRPC server reflection (for grpcurl/debugging)")

	abiCmd := newABICmd(g, stdout, stderr)
	abiCmd.AddCommand(newABIInspectCmd(g, stdout, stderr))
	abiCmd.AddCommand(newABIDiffCmd(g, stdout, stderr))

	root.AddCommand(
		newServeCmd(g, stdout, stderr),
		newEventsCmd(g, stdout, stderr),
		newLedgersCmd(g, stdout, stderr),
		newTransactionsCmd(g, stdout, stderr),
		newOperationsCmd(g, stdout, stderr),
		newSimulateCmd(g, stdout, stderr),
		abiCmd,
		newStorageCmd(g, stdout, stderr),
		newWASMCmd(g, stdout, stderr),
		newFeeStatsCmd(g, stdout, stderr),
		newContractsCmd(g, stdout, stderr),
		newTradesCmd(g, stdout, stderr),
		newHealthCmd(g, stdout, stderr),
		newDoctorCmd(g, stdout, stderr),
		newTxCmd(g, stdout, stderr),
		newDiffCmd(g, stdout, stderr),
		newGenerateTypesCmd(g, stdout, stderr),
		newAuditCmd(g, stdout, stderr),
		newAuditVerifyCmd(stdout, stderr),
		newAggregateCmd(g, stdout, stderr),
		newBenchmarkCmd(g, stdout, stderr),
		newRewindCmd(stdout),
		newStateCmd(g, stdout, stderr),
		newReplayCmd(g, stdout, stderr),
		newDLQReplayCmd(g, stdout, stderr),
		newConfigCmd(g, stdout, stderr),
		newVersionCmd(stdout),
		newCompletionCmd(stdout),
	)
	return root, g
}

func newVersionCmd(stdout io.Writer) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "version",
		Short: "Print the prism version and build metadata",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			info := currentBuildInfo()
			if asJSON {
				enc := json.NewEncoder(stdout)
				enc.SetEscapeHTML(false)
				return enc.Encode(info)
			}
			fmt.Fprintf(stdout, "prism %s\n", info.Version)
			commit := info.Commit
			if commit == "" {
				commit = "unknown"
			}
			fmt.Fprintf(stdout, "commit: %s\n", commit)
			if info.CommitTime != "" {
				fmt.Fprintf(stdout, "commit time: %s\n", info.CommitTime)
			}
			if info.Modified {
				fmt.Fprintln(stdout, "modified: true")
			}
			if info.GoVersion != "" {
				fmt.Fprintf(stdout, "go: %s\n", info.GoVersion)
			}
			if info.StellarGoSDK != "" {
				fmt.Fprintf(stdout, "go-stellar-sdk: %s\n", info.StellarGoSDK)
			}
			if info.StellarXDRLens != "" {
				fmt.Fprintf(stdout, "stellar-xdr-lens: %s\n", info.StellarXDRLens)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "print build metadata as JSON")
	return cmd
}

// ExitCode maps an error to a process exit code, and reports whether it
// should be printed.
// The meanings match lens: 0 success, 1 error, 2 a specific negative outcome
// the caller may want to branch on. Here 2 means the stream gapped, which is
// distinguishable from an ordinary failure so CI can treat it differently.
