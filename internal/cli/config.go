// Package cli implements the prism command-line interface.
//
// Commands are thin: they resolve configuration, construct a Source and a
// Sink, and hand both to a stream.Tailer. Anything worth testing lives in
// pkg/stream or pkg/sink so it is reachable without a process or a network.
//
// Flag names deliberately mirror stellar-xdr-lens where the concept is
// shared (--json, --color), so the two tools feel like one family.
package cli

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

// A Config is the resolved prism configuration for one invocation. It is the
// single place where persisted configuration files, environment variables and
// CLI flags meet, so the rest of the CLI can stay deterministic and
// offline-first: the file layer never makes network calls and never starts a
// background goroutine of its own.
//
// Resolution order (last writer wins):
//
//  1. ~/.config/prism/config.yaml
//  2. .prism.yaml in the current working directory
//  3. Environment variables prefixed with PRISM_
//  4. Explicit CLI flags, passed through after the above
//
// This order matches the Viper defaults and matches the request's two file
// paths exactly. If a flagged value is set, it always wins, which keeps the
// existing --rpc-url, --rpc-timeout, --color and --serve-* behaviour backward
// compatible: flags keep doing exactly what they did before, and
// configuration files only fill in values that were not otherwise supplied.
type Config struct {
	ConfigFile string
	Viper      *viper.Viper
	configured bool

	// RPCURLs is the resolved list of Soroban RPC endpoints, in priority order.
	// When nothing is configured it falls back to rpc.DefaultURL.
	RPCURLs []string

	// Timeout is the per-call RPC timeout.
	Timeout time.Duration

	// Color is one of "auto", "always" or "never".
	Color string

	// Serve addresses for the optional SSE/WS broadcast server.
	ServeSSE string
	ServeWS  string
}

// DefaultConfigFile returns the first candidate path Viper tries. It is
// exported so tests can assert the documented precedence without reaching into
// Viper itself.
func DefaultConfigFile() string {
	return filepath.Join(hostConfigDir(), "prism", "config.yaml")
}

// hostConfigDir returns the best-effort cross-platform XDG config home. When
// the conventional environment variable is unset or empty it falls back to the
// platform default, and on any unexpected error it falls back to a sensible
// on-disk directory rather than failing the whole process.
func hostConfigDir() string {
	dir, err := os.UserConfigDir()
	if err != nil || dir == "" {
		dir = os.Getenv("HOME")
		if dir == "" {
			dir = "."
		}
	}
	return dir
}

// NewConfig builds a Viper instance configured for the two prism config
// paths described above. It does not read anything yet; ResolveConfig does
// that after flags are known.
func NewConfig() *Config {
	v := viper.New()
	v.SetConfigType("yaml")

	// Explicit file path is set by SetConfigFile later, when the caller knows
	// whether a CLI --config was supplied. Until then, just register the search
	// paths so automatic discovery can find the two documented files.
	v.AddConfigPath(hostConfigDir())
	v.AddConfigPath(".")

	return &Config{
		Viper: v,
	}
}

// SetConfigFile points Viper at an explicit file path. When set, automatic
// discovery of the two default paths is disabled for this invocation, which is
// the normal behavior for an explicit --config flag.
func (c *Config) SetConfigFile(path string) {
	c.ConfigFile = path
}

// ResolveConfig reads configuration from the registered sources and returns
// the resolved Config. It is the function that actually touches the filesystem
// and the environment, so it is the one place that can return an
// OS-dependent error.
//
// When no configuration file is present, ResolveConfig still succeeds: prism
// keeps working with defaults plus environment variables and CLI flags. File
// parse failures (wrong YAML, wrong permissions) are returned as errors so a
// misconfigured machine fails loudly rather than silently ignoring the file.
func (c *Config) ResolveConfig() (*Config, error) {
	if c.ConfigFile != "" {
		c.Viper.SetConfigFile(c.ConfigFile)
	}
	configured := false
	if err := c.Viper.ReadInConfig(); err != nil {
		var fnf viper.ConfigFileNotFoundError
		if errors.As(err, &fnf) || os.IsNotExist(err) {
			// No file found yet; that is fine, defaults and env remain.
		} else {
			return nil, fmt.Errorf("reading prism config: %w", err)
		}
	} else {
		configured = true
	}

	c.configured = configured
	return c, nil
}

// RPCURLsFromConfig returns the RPC endpoints resolved from configuration,
// preferring an explicitly set CLI flag when one is supplied. Environment
// variables and config files are only used when the CLI flag is empty.
func (c *Config) RPCURLsFromConfig(fallbackURLs []string, envRPCURLs []string) []string {
	if len(fallbackURLs) > 0 {
		return fallbackURLs
	}
	if len(envRPCURLs) > 0 {
		return envRPCURLs
	}

	// Viper's automatic env binding handles PRISM_RPC_URL and
	// PRISM_RPC_URLS (comma-separated) once the keys are set. We expose the
	// specific field so callers do not have to know the env naming convention.
	if v := c.Viper.GetString("rpc-url"); v != "" {
		return splitURLs(v)
	}
	if v := c.Viper.GetString("rpc_urls"); v != "" {
		return splitURLs(v)
	}
	return nil
}

// RPCURLsFromEnv returns the endpoints parsed from the SOROBAN_RPC_URL style
// environment variable used by the existing rpc package, so config wiring can
// prefer the same source the existing code already trusts.
func RPCURLsFromEnv() []string {
	return rpc.ResolveURLs(nil)
}

// splitURLs splits a comma-separated or space-separated URL string into a
// slice, trimming whitespace and ignoring blanks.
func splitURLs(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range splitNoEmpty(raw, ",", " ") {
		if trimmed := part; trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// splitNoEmpty splits s on any of the given separators and returns the
// non-empty runes. The implementation is straightforward and deterministic; it
// exists so tests can exercise URL parsing without depending on Viper.
func splitNoEmpty(s string, seps ...string) []string {
	// Keep this internal-ish so the config package stays small.
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		for _, sep := range seps {
			if len(sep) > 0 && s[i:i+len(sep)] == sep {
				if seg := s[start:i]; seg != "" {
					out = append(out, seg)
				}
				i += len(sep) - 1
				start = i + 1
				break
			}
		}
	}
	if seg := s[start:]; seg != "" {
		out = append(out, seg)
	}
	return out
}

// ReloadConfig re-reads the current configuration source. It is useful for
// long-running commands that want to pick up a changed config file without
// restarting, and it is the one place where a change to an on-disk file is
// observed, so it returns any read error rather than swallowing it.
func (c *Config) ReloadConfig() error {
	if c.ConfigFile != "" {
		c.Viper.SetConfigFile(c.ConfigFile)
	}
	err := c.Viper.ReadInConfig()
	if err == nil {
		c.configured = true
	}
	return err
}

// IsConfigured reports whether a config file was actually loaded for this
// invocation. It is useful for diagnostics and for tests that want to assert
// the precedence behavior.
func (c *Config) IsConfigured() bool {
	return c.configured
}

// Cleanup runs any cleanup the config layer owns. Viper itself owns nothing
// that needs cleanup for these paths, so this is a no-op today, but it is the
// place to hook cleanup if a future config source acquires a goroutine or file
// handle. Calling it multiple times is safe.
func (c *Config) Cleanup() {
	// nothing owning goroutines or long-lived handles today
}

// SecretRedacted replaces secret values in logs, diagnostics, dry-run output
// and configuration dumps.
const SecretRedacted = "[REDACTED]"

// secretFlagSpec describes a flag whose value is a secret or embeds
// credentials. Every such flag accepts a literal value, @/path/to/file, or a
// sibling --<name>-file flag; PRISM_<FLAG> and PRISM_<FLAG>_FILE environment
// variables and the matching config keys work through the same layer.
type secretFlagSpec struct {
	Name      string
	Aliases   []string
	LegacyEnv []string
}

var secretFlagSpecs = []secretFlagSpec{
	{Name: "webhook-secret"},
	{Name: "sink-es-password"},
	{Name: "sink-es-api-key", LegacyEnv: []string{esAPIKeyEnvVar}},
	{Name: "sink-amqp-url"},
	{Name: "sink-nats", Aliases: []string{"sink-nats-url"}},
	{Name: "pg-dsn", Aliases: []string{"state-pg"}},
	{Name: "state-redis-url"},
	{Name: "amqp-url"},
	{Name: "clickhouse-password"},
	{Name: "timescale-dsn"},
	{Name: "sink-azure-connection-string", LegacyEnv: []string{azureConnStringEnvVar}},
	{Name: "sink-azure-client-secret", LegacyEnv: []string{azureClientSecretEnvVar}},
	{Name: "alert-telegram-token"},
	{Name: "alert-pagerduty-routing-key"},
}

// registerSecretFlags adds a sibling --<flag>-file flag for every secret flag
// present on cmd that does not already have one. The file flag is filled from
// the same environment and config layers as the primary flag.
func registerSecretFlags(cmd *cobra.Command) {
	if cmd == nil {
		return
	}
	flags := cmd.Flags()
	for _, spec := range secretFlagSpecs {
		for _, name := range append([]string{spec.Name}, spec.Aliases...) {
			if flags.Lookup(name) == nil {
				continue
			}
			fileFlag := name + "-file"
			if flags.Lookup(fileFlag) != nil {
				continue
			}
			flags.String(fileFlag, "", "read the value of --"+name+" from this file (keeps the secret off the command line)")
		}
	}
}

// secretFlagNames returns the set of secret flag names (with aliases) and the
// set of their sibling file flag names, so the generic config loop can leave
// them to applySecretFlags.
func secretFlagNames() (main, files map[string]bool) {
	main = make(map[string]bool)
	files = make(map[string]bool)
	for _, spec := range secretFlagSpecs {
		for _, name := range append([]string{spec.Name}, spec.Aliases...) {
			main[name] = true
			files[name+"-file"] = true
		}
	}
	return main, files
}

// readSecretValue resolves a raw flag, environment or config value. A value
// starting with @ is read from the file that follows; anything else is the
// literal secret. Trailing newlines are removed so a file written by echo or a
// Kubernetes secret mount yields the secret itself.
func readSecretValue(flagName, raw string) (string, error) {
	if !strings.HasPrefix(raw, "@") {
		return raw, nil
	}
	path := strings.TrimPrefix(raw, "@")
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("--%s: @ must be followed by a file path", flagName)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("--%s: reading secret file %q: %w", flagName, path, err)
	}
	return strings.TrimRight(string(data), "\r\n"), nil
}

// readSecretFile reads a secret from a path supplied by a sibling file flag or
// a *_FILE environment variable.
func readSecretFile(flagName, path string) (string, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return "", fmt.Errorf("--%s: secret file path is empty", flagName)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("--%s: reading secret file %q: %w", flagName, path, err)
	}
	return strings.TrimRight(string(data), "\r\n"), nil
}

// applySecretFlags resolves every secret-bearing flag from its CLI value, CLI
// file flag, environment variable, config key or legacy environment variable,
// in that order. It sets the primary flag through the flag set so validation
// and downstream code see the secret exactly as if it had been passed
// directly, and prints one warning when a literal secret came from the CLI.
func applySecretFlags(
	flags *pflag.FlagSet,
	v *viper.Viper,
	section string,
	lookupEnv func(string) (string, bool),
	cliChanged map[string]string,
	warn io.Writer,
) (map[string]string, error) {
	var errs []error
	var literalCLI []string
	sources := make(map[string]string)

	for _, spec := range secretFlagSpecs {
		var present []string
		for _, name := range append([]string{spec.Name}, spec.Aliases...) {
			if flags.Lookup(name) != nil {
				present = append(present, name)
			}
		}
		if len(present) == 0 {
			continue
		}
		target := present[0]
		resolved := ""
		have := false
		source := "default"
		for _, name := range present {
			sources[name] = "default"
			sources[name+"-file"] = "default"
		}

		// 1. Explicit CLI flag, including @/path/to/file.
		for _, name := range present {
			raw, ok := cliChanged[name]
			if !ok {
				continue
			}
			have = true
			source = "flag"
			if !strings.HasPrefix(raw, "@") && raw != "" {
				literalCLI = append(literalCLI, name)
			}
			val, err := readSecretValue(name, raw)
			if err != nil {
				errs = append(errs, err)
			} else {
				resolved = val
			}
			break
		}

		// 2. Sibling --<flag>-file on the command line.
		if !have {
			for _, name := range present {
				fileFlag := name + "-file"
				raw, ok := cliChanged[fileFlag]
				if !ok || strings.TrimSpace(raw) == "" {
					continue
				}
				have = true
				source = "flag"
				val, err := readSecretFile(fileFlag, raw)
				if err != nil {
					errs = append(errs, err)
				} else {
					resolved = val
				}
				break
			}
		}

		// 3. PRISM_<FLAG> environment variable, then PRISM_<FLAG>_FILE.
		if !have {
			for _, name := range present {
				envName := EnvVarForFlag(name)
				raw, ok := lookupEnv(envName)
				if !ok || strings.TrimSpace(raw) == "" {
					continue
				}
				have = true
				source = "env:" + envName
				val, err := readSecretValue(name, strings.TrimSpace(raw))
				if err != nil {
					errs = append(errs, fmt.Errorf("$%s: %w", envName, err))
				} else {
					resolved = val
				}
				break
			}
		}
		if !have {
			for _, name := range present {
				envName := EnvVarForFlag(name + "-file")
				raw, ok := lookupEnv(envName)
				if !ok || strings.TrimSpace(raw) == "" {
					continue
				}
				have = true
				source = "env:" + envName
				val, err := readSecretFile(name+"-file", raw)
				if err != nil {
					errs = append(errs, fmt.Errorf("$%s: %w", envName, err))
				} else {
					resolved = val
				}
				break
			}
		}

		// 4. Config key for the flag (command section then top level), then
		//    the config key for its sibling file flag.
		if !have {
			for _, name := range present {
				key, ok := configKey(v, section, name)
				if !ok {
					continue
				}
				values, err := configValues(v.Get(key))
				if err != nil {
					errs = append(errs, fmt.Errorf("config key %q: %w", key, err))
					have = true
					break
				}
				if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
					// Viper can report a false positive for a key that is a
					// prefix of a sibling key such as <name>-file; keep looking.
					continue
				}
				have = true
				source = "file:" + name
				val, err := readSecretValue(name, values[0])
				if err != nil {
					errs = append(errs, fmt.Errorf("config key %q: %w", key, err))
				} else {
					resolved = val
				}
				break
			}
		}
		if !have {
			for _, name := range present {
				fileFlag := name + "-file"
				key, ok := configKey(v, section, fileFlag)
				if !ok {
					continue
				}
				values, err := configValues(v.Get(key))
				if err != nil {
					errs = append(errs, fmt.Errorf("config key %q: %w", key, err))
					have = true
					break
				}
				if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
					continue
				}
				have = true
				source = "file:" + fileFlag
				val, err := readSecretFile(fileFlag, values[0])
				if err != nil {
					errs = append(errs, fmt.Errorf("config key %q: %w", key, err))
				} else {
					resolved = val
				}
				break
			}
		}

		// 5. Legacy dedicated environment variables, consulted last so the
		//    generic mapping and config keys keep their documented priority.
		if !have {
			for _, envName := range spec.LegacyEnv {
				raw, ok := lookupEnv(envName)
				if !ok || strings.TrimSpace(raw) == "" {
					continue
				}
				have = true
				source = "env:" + envName
				val, err := readSecretValue(spec.Name, strings.TrimSpace(raw))
				if err != nil {
					errs = append(errs, fmt.Errorf("$%s: %w", envName, err))
				} else {
					resolved = val
				}
				break
			}
		}

		sources[target] = source
		if have {
			if err := flags.Set(target, resolved); err != nil {
				errs = append(errs, fmt.Errorf("invalid value for --%s: %w", target, err))
			}
		}
	}

	if len(literalCLI) > 0 && warn != nil {
		fmt.Fprintf(warn,
			"prism: warning: secret passed on the command line (%s) is visible in process listings and shell history; use a PRISM_* environment variable or --<flag>-file (or @/path/to/file) instead\n",
			strings.Join(literalCLI, ", "))
	}
	return sources, errors.Join(errs...)
}

var (
	urlUserinfoRE = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.\-]*://)([^/\s@]+)@`)
	querySecretRE = regexp.MustCompile(`(?i)([?&](?:password|passwd|pwd|secret|token|api[_-]?key|access_token)=)([^&\s]+)`)
)

// IsSecretKey reports whether a configuration or log key holds a secret.
func IsSecretKey(key string) bool {
	k := strings.ToLower(strings.ReplaceAll(key, "_", "-"))
	for _, spec := range secretFlagSpecs {
		for _, name := range append([]string{spec.Name}, spec.Aliases...) {
			if k == name || k == name+"-file" {
				return true
			}
		}
	}
	for _, marker := range []string{"password", "secret", "token", "api-key", "apikey", "passphrase", "private-key", "credential"} {
		if strings.Contains(k, marker) {
			return true
		}
	}
	return false
}

// RedactURL masks credentials in URL userinfo and credential-bearing query
// parameters, even when the URL is embedded in a larger message.
func RedactURL(text string) string {
	text = urlUserinfoRE.ReplaceAllString(text, "${1}"+SecretRedacted+"@")
	text = querySecretRE.ReplaceAllString(text, "${1}"+SecretRedacted)
	return text
}

// RedactSecretString masks URL credentials and each supplied secret value in
// text. Empty secrets are ignored so a blank field never redacts the output.
func RedactSecretString(text string, secrets ...string) string {
	text = RedactURL(text)
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		text = strings.ReplaceAll(text, secret, SecretRedacted)
	}
	return text
}

// SecretPartsFromURL returns the credential values embedded in a URL or DSN so
// callers can redact them even when an error prints only the password.
func SecretPartsFromURL(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	if strings.HasPrefix(raw, "@") {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return out
	}
	if u.User != nil {
		if pw, ok := u.User.Password(); ok && pw != "" {
			out = append(out, pw)
		} else if user := u.User.Username(); user != "" {
			out = append(out, user)
		}
	}
	for name, values := range u.Query() {
		lower := strings.ToLower(name)
		if strings.Contains(lower, "pass") || strings.Contains(lower, "secret") ||
			strings.Contains(lower, "token") || strings.Contains(lower, "key") {
			out = append(out, values...)
		}
	}
	return out
}

// RedactConfigMap returns a deep copy of a configuration map with secret keys
// masked and credentials removed from URL values.
func RedactConfigMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = redactConfigValue(key, value)
	}
	return out
}

func redactConfigValue(key string, value any) any {
	if IsSecretKey(key) {
		if s, ok := value.(string); ok && s == "" {
			return ""
		}
		return SecretRedacted
	}
	switch v := value.(type) {
	case map[string]any:
		return RedactConfigMap(v)
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = redactConfigValue(key, item)
		}
		return out
	case string:
		return RedactURL(v)
	default:
		return value
	}
}

// RedactedConfig returns the loaded settings with secret values masked. It is
// the safe form for diagnostics, logs and configuration dumps.
func (c *Config) RedactedConfig() map[string]any {
	if c == nil || c.Viper == nil {
		return nil
	}
	return RedactConfigMap(c.Viper.AllSettings())
}

// secretValues collects every secret value known to the stream flags,
// including credentials embedded in URLs, so dry-run output can redact them.
func (s *streamFlags) secretValues() []string {
	var out []string
	add := func(raw string) {
		if raw == "" {
			return
		}
		out = append(out, raw)
		out = append(out, SecretPartsFromURL(raw)...)
	}
	add(s.sinks.webhookSecret)
	add(s.sinks.esPassword)
	add(s.sinks.esAPIKey)
	add(s.sinks.amqpURL)
	add(s.sinks.natsURL)
	add(s.sinks.clickhousePassword)
	add(s.sinks.resolvedTimescaleDSN())
	add(s.sinks.resolvedAzureConnectionString())
	add(s.sinks.resolvedAzureClientSecret())
	add(s.sinks.resolvedTelegramToken())
	add(s.sinks.resolvedPagerDutyKey())
	add(s.pgDSN)
	add(s.statePG)
	add(s.stateRedisURL)
	add(s.amqpURL)
	return out
}

// redactingWriter masks known secret values before writing bytes to the
// underlying writer. It preserves short writes for fmt.Fprint callers.
type redactingWriter struct {
	w       io.Writer
	secrets []string
}

func newRedactingWriter(w io.Writer, secrets []string) io.Writer {
	if w == nil {
		return nil
	}
	return &redactingWriter{w: w, secrets: secrets}
}

func (r *redactingWriter) Write(p []byte) (int, error) {
	clean := RedactSecretString(string(p), r.secrets...)
	if _, err := io.WriteString(r.w, clean); err != nil {
		return 0, err
	}
	return len(p), nil
}
