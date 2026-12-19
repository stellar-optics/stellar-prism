package cli

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

type doctorFlags struct {
	stateFile    string
	kafkaBrokers []string
	kafkaTopic   string
	timescaleDSN string
	pgDSN        string
	cloudBucket  string
	cloudURL     string
	esURL        string
}

func (df *doctorFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&df.stateFile, "state-file", ".prism.state",
		"state directory or file path to check permissions and locking")
	cmd.Flags().StringSliceVar(&df.kafkaBrokers, "kafka-brokers", nil,
		"Kafka broker addresses (host:port) to test connectivity")
	cmd.Flags().StringVar(&df.kafkaTopic, "kafka-topic", "",
		"Kafka topic for sink connectivity")
	cmd.Flags().StringVar(&df.timescaleDSN, "timescale-dsn", "",
		"PostgreSQL/TimescaleDB connection string to test connectivity (default $PRISM_TIMESCALE_DSN; also @/path/to/file or --timescale-dsn-file)")
	cmd.Flags().StringVar(&df.pgDSN, "pg-dsn", "",
		"alias for --timescale-dsn (also @/path/to/file or --pg-dsn-file)")
	cmd.Flags().StringVar(&df.cloudBucket, "cloud-bucket", "",
		"S3 or GCS cloud storage bucket to test")
	cmd.Flags().StringVar(&df.cloudURL, "cloud-url", "",
		"custom cloud storage endpoint URL")
	cmd.Flags().StringVar(&df.esURL, "sink-es-url", "",
		"Elasticsearch or OpenSearch endpoint to test connectivity")
}

type checkStatus int

const (
	statusSuccess checkStatus = iota
	statusWarning
	statusFailure
)

type checkResult struct {
	status  checkStatus
	title   string
	message string
}

func formatCheck(res checkResult, colorEnabled bool) string {
	var symbol string
	switch res.status {
	case statusSuccess:
		if colorEnabled {
			symbol = "\033[32m[✓]\033[0m"
		} else {
			symbol = "[✓]"
		}
	case statusWarning:
		if colorEnabled {
			symbol = "\033[33m[!]\033[0m"
		} else {
			symbol = "[!]"
		}
	case statusFailure:
		if colorEnabled {
			symbol = "\033[31m[✗]\033[0m"
		} else {
			symbol = "[✗]"
		}
	}

	if res.message != "" {
		return fmt.Sprintf("%s %s: %s", symbol, res.title, res.message)
	}
	return fmt.Sprintf("%s %s", symbol, res.title)
}

// NewDoctorCommand builds the standalone doctor command with default global flags.
func NewDoctorCommand(stdout, stderr io.Writer) *cobra.Command {
	g := &globalFlags{}
	return newDoctorCmd(g, stdout, stderr)
}

func newDoctorCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	var df doctorFlags

	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Inspect RPC connectivity, configured sinks, state permissions and system limits",
		Long: `doctor runs diagnostic health checks against Soroban RPC nodes, configured sinks,
state directories, and system file descriptor limits to verify operational readiness.

It exits 0 if all required checks pass, or 1 if any critical checks fail.`,
		Example: `  # Test default or environment configuration
  prism doctor

  # Test against a specific RPC URL and testnet
  prism doctor --rpc-url https://soroban-testnet.stellar.org --network testnet

  # Test specific config file and sinks
  prism doctor --config /path/to/.prism.yaml
  prism doctor --timescale-dsn "$DATABASE_URL" --state-file .prism.state`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if ctx == nil {
				ctx = context.Background()
			}

			// Resolve configuration if --config was provided or discovered
			cfg := NewConfig()
			if g.configFile != "" {
				cfg.SetConfigFile(g.configFile)
			}
			if resolved, err := cfg.ResolveConfig(); err == nil && resolved != nil {
				if len(g.rpcURLs) == 0 {
					if urls := resolved.RPCURLsFromConfig(nil, nil); len(urls) > 0 {
						g.rpcURLs = urls
					}
				}
				if df.timescaleDSN == "" {
					if v := resolved.Viper.GetString("timescale-dsn"); v != "" {
						df.timescaleDSN = v
					} else if v := resolved.Viper.GetString("pg-dsn"); v != "" {
						df.timescaleDSN = v
					}
				}
				if df.esURL == "" {
					if v := resolved.Viper.GetString("sink-es-url"); v != "" {
						df.esURL = v
					}
				}
				if len(df.kafkaBrokers) == 0 {
					if v := resolved.Viper.GetStringSlice("kafka-brokers"); len(v) > 0 {
						df.kafkaBrokers = v
					}
				}
				if df.cloudBucket == "" {
					if v := resolved.Viper.GetString("cloud-bucket"); v != "" {
						df.cloudBucket = v
					}
				}
			}

			// Also inspect environment defaults for DSN if empty
			if df.timescaleDSN == "" && df.pgDSN != "" {
				df.timescaleDSN = df.pgDSN
			}
			if df.timescaleDSN == "" {
				if envDSN := os.Getenv(envPGDSN); envDSN != "" {
					df.timescaleDSN = envDSN
				} else if envTS := os.Getenv("PRISM_TIMESCALE_DSN"); envTS != "" {
					df.timescaleDSN = envTS
				}
			}

			color, err := parseColorMode(g.color)
			if err != nil {
				return err
			}
			colorEnabled := color.enabled(stdout)

			var results []checkResult
			hasCriticalFailures := false

			// 0. Build identity: the same metadata `prism version` prints,
			// so a doctor report says exactly which binary is running.
			results = append(results, checkBuildInfo())

			// 1. RPC Connectivity Checks
			rpcResults := checkRPCConnectivity(ctx, g)
			for _, r := range rpcResults {
				results = append(results, r)
				if r.status == statusFailure {
					hasCriticalFailures = true
				}
			}

			// 2. Sinks Connectivity Checks
			sinkResults := checkSinksConnectivity(ctx, df)
			for _, r := range sinkResults {
				results = append(results, r)
				if r.status == statusFailure {
					hasCriticalFailures = true
				}
			}

			// 3. State Directory Permissions Checks
			stateResult := checkStatePermissions(df.stateFile)
			results = append(results, stateResult)
			if stateResult.status == statusFailure {
				hasCriticalFailures = true
			}

			// 4. System Limits Checks
			limitResult := checkSystemLimits()
			results = append(results, limitResult)
			if limitResult.status == statusFailure {
				hasCriticalFailures = true
			}

			// Output results. Redact every known secret and URL credential so a
			// DSN, API key or authenticated endpoint never reaches the report.
			out := newRedactingWriter(stdout, doctorSecretValues(df, g))
			for _, res := range results {
				fmt.Fprintln(out, formatCheck(res, colorEnabled))
			}

			fmt.Fprintln(out)
			if hasCriticalFailures {
				summary := "Doctor detected 1 or more critical issues."
				if colorEnabled {
					fmt.Fprintf(out, "\033[31m%s\033[0m\n", summary)
				} else {
					fmt.Fprintln(out, summary)
				}
				return &ExitCodeError{Code: 1, Message: summary}
			}

			summary := "All required checks passed."
			if colorEnabled {
				fmt.Fprintf(out, "\033[32m%s\033[0m\n", summary)
			} else {
				fmt.Fprintln(out, summary)
			}
			return nil
		},
	}

	df.register(cmd)
	registerSecretFlags(cmd)
	return cmd
}

// doctorSecretValues collects the secret values doctor may hold, including
// credentials embedded in URLs and DSNs and those read from the environment.
func doctorSecretValues(df doctorFlags, g *globalFlags) []string {
	var out []string
	add := func(raw string) {
		if raw == "" {
			return
		}
		out = append(out, raw)
		out = append(out, SecretPartsFromURL(raw)...)
	}
	add(df.timescaleDSN)
	add(df.pgDSN)
	add(df.esURL)
	add(df.cloudURL)
	add(os.Getenv(envPGDSN))
	add(os.Getenv("PRISM_TIMESCALE_DSN"))
	for _, raw := range g.rpcURLs {
		add(raw)
	}
	return out
}

// checkBuildInfo reports the running binary's version, commit, Go version and
// SDK module versions.
func checkBuildInfo() checkResult {
	info := currentBuildInfo()
	details := []string{"version " + info.Version}
	if info.Commit != "" {
		details = append(details, "commit "+info.Commit)
	}
	if info.Modified {
		details = append(details, "modified")
	}
	if info.GoVersion != "" {
		details = append(details, "go "+info.GoVersion)
	}
	if info.StellarGoSDK != "" {
		details = append(details, "go-stellar-sdk "+info.StellarGoSDK)
	}
	if info.StellarXDRLens != "" {
		details = append(details, "stellar-xdr-lens "+info.StellarXDRLens)
	}
	return checkResult{
		status:  statusSuccess,
		title:   "Build",
		message: strings.Join(details, ", "),
	}
}

func checkRPCConnectivity(ctx context.Context, g *globalFlags) []checkResult {
	urls := rpc.ResolveURLs(g.rpcURLs)
	maxLag := g.rpcMaxLag
	if maxLag == 0 {
		maxLag = rpc.DefaultPoolMaxLag
	}

	type probedEndpoint struct {
		url                string
		title              string
		constructErr       error
		networkMismatch    string
		healthStatus       string
		latestLedger       uint32
		oldestLedger       uint32
		protocolVersion    int
		rpcVersion         string
		captiveCoreVersion string
		isHealthy          bool
	}

	probed := make([]probedEndpoint, 0, len(urls))
	var bestLatest uint32

	for _, endpoint := range urls {
		pe := probedEndpoint{
			url:       endpoint,
			title:     fmt.Sprintf("RPC Node (%s)", endpoint),
			isHealthy: true,
		}

		probeCtx, cancel := context.WithTimeout(ctx, g.timeout)
		client, err := newClient([]string{endpoint}, g.timeout)
		if err != nil {
			cancel()
			pe.constructErr = err
			pe.isHealthy = false
			probed = append(probed, pe)
			continue
		}

		// Probe getHealth
		if hc, ok := client.(rpc.HealthClient); ok {
			hResp, hErr := hc.GetHealth(probeCtx)
			if hErr != nil {
				pe.isHealthy = false
				pe.healthStatus = fmt.Sprintf("unhealthy (%v)", hErr)
			} else {
				pe.healthStatus = hResp.Status
				pe.latestLedger = hResp.LatestLedger
				pe.oldestLedger = hResp.OldestLedger
				if hResp.Status != rpc.HealthStatusHealthy {
					pe.isHealthy = false
				}
			}
		}

		// Probe getNetwork
		if nc, ok := client.(rpc.NetworkClient); ok {
			nResp, nErr := nc.GetNetwork(probeCtx)
			if nErr != nil {
				if pe.isHealthy {
					pe.healthStatus += fmt.Sprintf(" (network error: %v)", nErr)
				}
			} else {
				pe.protocolVersion = nResp.ProtocolVersion
				if !g.skipNetworkCheck {
					expected, expErr := rpc.ExpectedPassphrase(g.network)
					if expErr == nil && nResp.Passphrase != expected {
						pe.networkMismatch = fmt.Sprintf("network passphrase mismatch: expected %q, got %q", expected, nResp.Passphrase)
						pe.isHealthy = false
					}
				}
			}
		}

		// Probe getVersionInfo
		if vc, ok := client.(rpc.VersionInfoClient); ok {
			vResp, vErr := vc.GetVersionInfo(probeCtx)
			if vErr == nil {
				pe.rpcVersion = vResp.Version
				pe.captiveCoreVersion = vResp.CaptiveCoreVersion
				if pe.protocolVersion == 0 && vResp.ProtocolVersion > 0 {
					pe.protocolVersion = int(vResp.ProtocolVersion)
				}
			}
		}

		// If neither HealthClient nor NetworkClient populated latestLedger, test GetLatestLedger
		if pe.latestLedger == 0 && pe.networkMismatch == "" {
			if lResp, lErr := client.GetLatestLedger(probeCtx); lErr == nil {
				pe.latestLedger = lResp.Sequence
			}
		}

		cancel()

		if pe.isHealthy && pe.latestLedger > bestLatest {
			bestLatest = pe.latestLedger
		}
		probed = append(probed, pe)
	}

	results := make([]checkResult, 0, len(probed))
	for _, pe := range probed {
		if pe.constructErr != nil {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   pe.title,
				message: fmt.Sprintf("failed to construct client: %v", pe.constructErr),
			})
			continue
		}
		if pe.networkMismatch != "" {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   pe.title,
				message: pe.networkMismatch,
			})
			continue
		}
		if !pe.isHealthy {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   pe.title,
				message: fmt.Sprintf("state: %s, probe failed: %s", rpc.EndpointStateUnhealthy, pe.healthStatus),
			})
			continue
		}

		var lag uint32
		if bestLatest > pe.latestLedger && pe.latestLedger > 0 {
			lag = bestLatest - pe.latestLedger
		}
		state := rpc.EndpointStateHealthy
		status := statusSuccess
		if maxLag > 0 && lag > maxLag {
			state = rpc.EndpointStateLagging
			status = statusWarning
		}

		details := []string{fmt.Sprintf("state: %s", state)}
		if pe.latestLedger > 0 {
			details = append(details, fmt.Sprintf("latest ledger: %d", pe.latestLedger))
		}
		if pe.oldestLedger > 0 {
			details = append(details, fmt.Sprintf("oldest ledger: %d", pe.oldestLedger))
		}
		if len(probed) > 1 || lag > 0 {
			details = append(details, fmt.Sprintf("lag: %d", lag))
		}
		if pe.rpcVersion != "" {
			details = append(details, fmt.Sprintf("rpc: %s", pe.rpcVersion))
		}
		if pe.captiveCoreVersion != "" {
			details = append(details, fmt.Sprintf("captive-core: %s", pe.captiveCoreVersion))
		}
		if pe.protocolVersion > 0 {
			details = append(details, fmt.Sprintf("protocol: %d", pe.protocolVersion))
		}
		if g.network != "" {
			details = append(details, fmt.Sprintf("network: %s", g.network))
		}

		if pe.protocolVersion > int(rpc.SupportedProtocols.Max) {
			status = statusWarning
			details = append(details, fmt.Sprintf("warning: protocol %d is newer than supported max %d", pe.protocolVersion, rpc.SupportedProtocols.Max))
		}

		results = append(results, checkResult{
			status:  status,
			title:   pe.title,
			message: strings.Join(details, ", "),
		})
	}

	return results
}

func checkSinksConnectivity(ctx context.Context, df doctorFlags) []checkResult {
	var results []checkResult
	configuredSinks := 0

	// Kafka Check
	if len(df.kafkaBrokers) > 0 || df.kafkaTopic != "" {
		configuredSinks++
		title := "Sink (Kafka)"
		if len(df.kafkaBrokers) == 0 {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   title,
				message: "--kafka-topic configured without --kafka-brokers",
			})
		} else {
			allReachable := true
			var unreachable []string
			for _, broker := range df.kafkaBrokers {
				d := net.Dialer{Timeout: 3 * time.Second}
				conn, err := d.DialContext(ctx, "tcp", broker)
				if err != nil {
					allReachable = false
					unreachable = append(unreachable, fmt.Sprintf("%s (%v)", broker, err))
				} else {
					_ = conn.Close()
				}
			}
			if allReachable {
				results = append(results, checkResult{
					status:  statusSuccess,
					title:   title,
					message: fmt.Sprintf("%d broker(s) reachable", len(df.kafkaBrokers)),
				})
			} else {
				results = append(results, checkResult{
					status:  statusFailure,
					title:   title,
					message: fmt.Sprintf("cannot connect to brokers: %s", strings.Join(unreachable, ", ")),
				})
			}
		}
	}

	// PostgreSQL / TimescaleDB Check
	if df.timescaleDSN != "" {
		configuredSinks++
		title := "Sink (PostgreSQL/TimescaleDB)"
		db, err := sql.Open(pgDriverName, df.timescaleDSN)
		if err != nil {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   title,
				message: fmt.Sprintf("failed to parse DSN: %v", err),
			})
		} else {
			defer db.Close()
			pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			if err := db.PingContext(pingCtx); err != nil {
				results = append(results, checkResult{
					status:  statusFailure,
					title:   title,
					message: fmt.Sprintf("ping failed: %v", err),
				})
			} else {
				results = append(results, checkResult{
					status:  statusSuccess,
					title:   title,
					message: "database ping successful",
				})
			}
		}
	}

	// Elasticsearch Check
	if df.esURL != "" {
		configuredSinks++
		title := "Sink (Elasticsearch)"
		client := &http.Client{Timeout: 3 * time.Second}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, df.esURL, nil)
		if err != nil {
			results = append(results, checkResult{
				status:  statusFailure,
				title:   title,
				message: fmt.Sprintf("invalid URL: %v", err),
			})
		} else {
			resp, err := client.Do(req)
			if err != nil {
				results = append(results, checkResult{
					status:  statusFailure,
					title:   title,
					message: fmt.Sprintf("endpoint unreachable: %v", err),
				})
			} else {
				_ = resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 500 {
					results = append(results, checkResult{
						status:  statusSuccess,
						title:   title,
						message: fmt.Sprintf("endpoint reachable (HTTP %d)", resp.StatusCode),
					})
				} else {
					results = append(results, checkResult{
						status:  statusWarning,
						title:   title,
						message: fmt.Sprintf("unexpected HTTP response %d", resp.StatusCode),
					})
				}
			}
		}
	}

	// Cloud Storage Check (S3 / GCS)
	if df.cloudBucket != "" || df.cloudURL != "" {
		configuredSinks++
		title := "Sink (Cloud Storage)"
		if df.cloudURL != "" {
			client := &http.Client{Timeout: 3 * time.Second}
			req, err := http.NewRequestWithContext(ctx, http.MethodHead, df.cloudURL, nil)
			if err != nil {
				results = append(results, checkResult{
					status:  statusFailure,
					title:   title,
					message: fmt.Sprintf("invalid endpoint URL: %v", err),
				})
			} else {
				resp, err := client.Do(req)
				if err != nil {
					results = append(results, checkResult{
						status:  statusFailure,
						title:   title,
						message: fmt.Sprintf("endpoint unreachable: %v", err),
					})
				} else {
					_ = resp.Body.Close()
					results = append(results, checkResult{
						status:  statusSuccess,
						title:   title,
						message: fmt.Sprintf("endpoint reachable for bucket %q", df.cloudBucket),
					})
				}
			}
		} else {
			results = append(results, checkResult{
				status:  statusSuccess,
				title:   title,
				message: fmt.Sprintf("configured bucket %q", df.cloudBucket),
			})
		}
	}

	if configuredSinks == 0 {
		results = append(results, checkResult{
			status:  statusWarning,
			title:   "Sinks",
			message: "no external sinks configured (streaming to stdout)",
		})
	}

	return results
}

func checkStatePermissions(statePath string) checkResult {
	title := fmt.Sprintf("State Directory (%s)", statePath)
	targetDir := statePath
	if filepath.Ext(statePath) != "" {
		targetDir = filepath.Dir(statePath)
	}

	// 1. Ensure directory exists
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return checkResult{
			status:  statusFailure,
			title:   title,
			message: fmt.Sprintf("directory creation failed: %v", err),
		}
	}

	// 2. Read directory
	if _, err := os.ReadDir(targetDir); err != nil {
		return checkResult{
			status:  statusFailure,
			title:   title,
			message: fmt.Sprintf("directory not readable: %v", err),
		}
	}

	// 3. Write probe file
	probePath := filepath.Join(targetDir, fmt.Sprintf(".doctor_probe_%d", time.Now().UnixNano()))
	if err := os.WriteFile(probePath, []byte("probe"), 0o600); err != nil {
		return checkResult{
			status:  statusFailure,
			title:   title,
			message: fmt.Sprintf("directory not writable: %v", err),
		}
	}
	_ = os.Remove(probePath)

	// 4. File Lock check
	if err := checkDirectoryFileLock(targetDir); err != nil {
		return checkResult{
			status:  statusWarning,
			title:   title,
			message: fmt.Sprintf("readable, writable, but lock check warned: %v", err),
		}
	}

	return checkResult{
		status:  statusSuccess,
		title:   title,
		message: "readable, writable, file lock acquired",
	}
}

func checkSystemLimits() checkResult {
	title := "System Limits"
	msg, ok, err := checkSystemFileDescriptorLimits()
	if err != nil {
		return checkResult{
			status:  statusWarning,
			title:   title,
			message: fmt.Sprintf("unable to determine descriptor limits: %v", err),
		}
	}
	if !ok {
		return checkResult{
			status:  statusWarning,
			title:   title,
			message: msg,
		}
	}
	return checkResult{
		status:  statusSuccess,
		title:   title,
		message: msg,
	}
}
