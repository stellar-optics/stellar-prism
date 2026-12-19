package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stellar/go-stellar-sdk/network"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

type secretToyTree struct {
	root   *cobra.Command
	cmd    *cobra.Command
	stderr *bytes.Buffer
	values map[string]*string
}

func newSecretToyTree(t *testing.T, args ...string) *secretToyTree {
	t.Helper()
	root := &cobra.Command{Use: "prism"}
	cmd := &cobra.Command{Use: "events", RunE: func(*cobra.Command, []string) error { return nil }}
	values := make(map[string]*string, len(secretFlagSpecs))
	for _, spec := range secretFlagSpecs {
		v := new(string)
		values[spec.Name] = v
		cmd.Flags().StringVar(v, spec.Name, "", "")
	}
	registerSecretFlags(cmd)
	root.AddCommand(cmd)

	var stderr bytes.Buffer
	root.SetErr(&stderr)
	root.SetOut(&stderr)

	found, rest, err := root.Find(append([]string{"events"}, args...))
	if err != nil {
		t.Fatalf("find: %v", err)
	}
	if err := found.ParseFlags(rest); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	return &secretToyTree{root: root, cmd: found, stderr: &stderr, values: values}
}

func writeSecretFile(t *testing.T, path, body string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestSecretFlagSourcesAndPrecedence is the acceptance table test: every
// secret-bearing flag accepts a literal flag, @file, a sibling --flag-file
// flag, its PRISM_* environment variable, *_FILE environment variable and
// config key, with documented precedence.
func TestSecretFlagSourcesAndPrecedence(t *testing.T) {
	t.Parallel()
	for _, spec := range secretFlagSpecs {
		t.Run(spec.Name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			secretFile := writeSecretFile(t, filepath.Join(dir, spec.Name+".secret"), "file-"+spec.Name+"-secret\n")
			const (
				flagSecret   = "flag-secret-value"
				envSecret    = "env-secret-value"
				configSecret = "config-secret-value"
			)
			envName := EnvVarForFlag(spec.Name)

			tests := []struct {
				name     string
				args     []string
				env      map[string]string
				config   string
				want     string
				wantWarn bool
			}{
				{
					name:     "literal flag",
					args:     []string{"--" + spec.Name, flagSecret},
					want:     flagSecret,
					wantWarn: true,
				},
				{
					name: "at file flag",
					args: []string{"--" + spec.Name, "@" + secretFile},
					want: "file-" + spec.Name + "-secret",
				},
				{
					name: "sibling file flag",
					args: []string{"--" + spec.Name + "-file", secretFile},
					want: "file-" + spec.Name + "-secret",
				},
				{
					name: "environment value",
					env:  map[string]string{envName: envSecret},
					want: envSecret,
				},
				{
					name: "environment at file",
					env:  map[string]string{envName: "@" + secretFile},
					want: "file-" + spec.Name + "-secret",
				},
				{
					name: "environment file variable",
					env:  map[string]string{envName + "_FILE": secretFile},
					want: "file-" + spec.Name + "-secret",
				},
				{
					name:   "config value",
					config: spec.Name + ": " + configSecret + "\n",
					want:   configSecret,
				},
				{
					name:   "config file value",
					config: spec.Name + "-file: " + secretFile + "\n",
					want:   "file-" + spec.Name + "-secret",
				},
				{
					name:     "flag beats environment and config",
					args:     []string{"--" + spec.Name, flagSecret},
					env:      map[string]string{envName: envSecret},
					config:   spec.Name + ": " + configSecret + "\n",
					want:     flagSecret,
					wantWarn: true,
				},
				{
					name:   "environment beats config",
					env:    map[string]string{envName: envSecret},
					config: spec.Name + ": " + configSecret + "\n",
					want:   envSecret,
				},
				{
					name:   "sibling file flag beats environment",
					args:   []string{"--" + spec.Name + "-file", secretFile},
					env:    map[string]string{envName: envSecret},
					config: spec.Name + ": " + configSecret + "\n",
					want:   "file-" + spec.Name + "-secret",
				},
				{
					name:   "literal flag beats sibling file flag",
					args:   []string{"--" + spec.Name, flagSecret, "--" + spec.Name + "-file", secretFile},
					env:    map[string]string{envName: envSecret},
					config: spec.Name + ": " + configSecret + "\n",
					want:   flagSecret,
					// The file flag is ignored when the primary flag is present.
					wantWarn: true,
				},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					tree := newSecretToyTree(t, tc.args...)
					src := configSources{
						userFile:    filepath.Join(dir, "absent-user.yaml"),
						projectFile: filepath.Join(dir, "absent-project.yaml"),
						lookupEnv:   envFrom(tc.env),
					}
					if tc.config != "" {
						src.projectFile = writeSecretFile(t, filepath.Join(t.TempDir(), spec.Name+"-config.yaml"), tc.config)
					}
					if err := applyConfigSources(tree.cmd, src); err != nil {
						t.Fatalf("applyConfigSources: %v", err)
					}
					if got := tree.cmd.Flags().Lookup(spec.Name).Value.String(); got != tc.want {
						t.Errorf("--%s = %q, want %q", spec.Name, got, tc.want)
					}
					if got := *tree.values[spec.Name]; got != tc.want {
						t.Errorf("bound value = %q, want %q", got, tc.want)
					}
					gotWarn := strings.Contains(tree.stderr.String(), "warning:")
					if gotWarn != tc.wantWarn {
						t.Errorf("warning printed = %v, want %v (stderr: %q)", gotWarn, tc.wantWarn, tree.stderr.String())
					}
					if strings.Contains(tree.stderr.String(), flagSecret) {
						t.Errorf("warning leaked the literal secret: %q", tree.stderr.String())
					}
				})
			}
		})
	}
}

// TestSecretWarningIsPrintedOnce covers the one-time command-line warning,
// including when several literal secrets are passed together.
func TestSecretWarningIsPrintedOnce(t *testing.T) {
	t.Parallel()
	tree := newSecretToyTree(t,
		"--webhook-secret", "webhook-literal-secret",
		"--sink-es-password", "es-literal-secret",
		"--pg-dsn", "postgres://user:pg-literal-secret@localhost/db",
	)
	src := configSources{
		userFile:    filepath.Join(t.TempDir(), "absent.yaml"),
		projectFile: filepath.Join(t.TempDir(), "absent.yaml"),
		lookupEnv:   envFrom(nil),
	}
	if err := applyConfigSources(tree.cmd, src); err != nil {
		t.Fatalf("applyConfigSources: %v", err)
	}
	stderr := tree.stderr.String()
	if got := strings.Count(stderr, "warning:"); got != 1 {
		t.Fatalf("warning lines = %d, want 1 (stderr: %q)", got, stderr)
	}
	for _, secret := range []string{"webhook-literal-secret", "es-literal-secret", "pg-literal-secret"} {
		if strings.Contains(stderr, secret) {
			t.Errorf("warning leaked secret %q: %q", secret, stderr)
		}
	}
}

// TestSecretNotInDryRunOutput asserts that no secret value passed to a
// streaming command appears in --dry-run stdout, stderr or the returned error.
func TestSecretNotInDryRunOutput(t *testing.T) {
	srv := fakerpc.NewServer(fakerpc.MakeEvents(25000, 1), fakerpc.WithPageLimit(10))
	withFake(t, srv)

	secrets := map[string]string{
		"webhook-secret":  "dryrun-webhook-secret-9f3a",
		"es-password":     "dryrun-es-password-7b2c",
		"es-api-key":      "dryrun-es-api-key-1d4e",
		"pg-dsn":          "dryrun-pg-dsn-5a6b",
		"state-redis-url": "dryrun-redis-password-8c9d",
		"amqp-url":        "dryrun-amqp-password-3e4f",
	}
	args := []string{
		"events", "--from", "25000", "--dry-run",
		"--webhook-url", "http://127.0.0.1:1",
		"--webhook-secret", secrets["webhook-secret"],
		"--sink-es-url", "http://127.0.0.1:1",
		"--sink-es-password", secrets["es-password"],
		"--sink-es-api-key", secrets["es-api-key"],
		"--pg-dsn", "postgres://user:" + secrets["pg-dsn"] + "@127.0.0.1:1/db",
		"--state-redis-url", "redis://user:" + secrets["state-redis-url"] + "@127.0.0.1:1/0",
		"--amqp-url", "amqp://user:" + secrets["amqp-url"] + "@127.0.0.1:1/",
		"--amqp-queue", "events",
	}
	stdout, stderr, err := run(t, args...)
	combined := stdout + stderr
	if err != nil {
		combined += err.Error()
	}
	for name, secret := range secrets {
		if strings.Contains(combined, secret) {
			t.Errorf("dry-run output leaked %s value %q\n%s", name, secret, combined)
		}
	}
	if !strings.Contains(stderr, "warning:") {
		t.Errorf("expected one-time command-line secret warning in stderr: %q", stderr)
	}
}

// TestSecretNotInDoctorOutput asserts that DSNs, authenticated RPC endpoints
// and authenticated sink URLs are redacted from prism doctor output.
func TestSecretNotInDoctorOutput(t *testing.T) {
	client := &doctorFakeClient{
		healthResp: protocol.GetHealthResponse{
			Status:       rpc.HealthStatusHealthy,
			LatestLedger: 500,
		},
		netResp: protocol.GetNetworkResponse{
			Passphrase:      network.TestNetworkPassphrase,
			ProtocolVersion: 22,
		},
	}
	withDoctorFake(t, client)

	const (
		dsnSecret = "doctor-pg-secret-6a7b"
		rpcSecret = "doctor-rpc-secret-8c9d"
		esSecret  = "doctor-es-secret-2e3f"
	)
	stdout, stderr, err := run(t, "doctor",
		"--state-file", filepath.Join(t.TempDir(), "state"),
		"--network", "testnet",
		"--color", "never",
		"--pg-dsn", "postgres://user:"+dsnSecret+"@127.0.0.1:1/db",
		"--rpc-url", "http://user:"+rpcSecret+"@127.0.0.1:1",
		"--sink-es-url", "http://user:"+esSecret+"@127.0.0.1:1",
	)
	combined := stdout + stderr
	if err != nil {
		combined += err.Error()
	}
	for _, secret := range []string{dsnSecret, rpcSecret, esSecret} {
		if strings.Contains(combined, secret) {
			t.Errorf("doctor output leaked secret %q\n%s", secret, combined)
		}
	}
}

func TestJSONLoggerRedactsSecrets(t *testing.T) {
	var buf bytes.Buffer
	logger := NewJSONLogger(&buf, "prism")
	const (
		password = "logger-password-secret"
		apiKey   = "logger-api-key-secret"
		dsnPass  = "logger-dsn-password-secret"
		urlPass  = "logger-url-password-secret"
	)
	logger.Info("sink configured",
		"password", password,
		"api_key", apiKey,
		"dsn", "postgres://user:"+dsnPass+"@db/prism",
		"url", "amqp://user:"+urlPass+"@broker:5672/",
		"note", "redis://user:"+urlPass+"@cache:6379/0",
	)
	out := buf.String()
	for _, secret := range []string{password, apiKey, dsnPass, urlPass} {
		if strings.Contains(out, secret) {
			t.Errorf("JSON log leaked secret %q: %s", secret, out)
		}
	}
	if !strings.Contains(out, SecretRedacted) {
		t.Errorf("JSON log did not mark redaction: %s", out)
	}
	var entry Entry
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("log line is not valid JSON: %v\n%s", err, out)
	}
}

func TestRedactedConfigDump(t *testing.T) {
	c := NewConfig()
	c.Viper.Set("webhook-secret", "config-webhook-secret")
	c.Viper.Set("sink-es-api-key", "config-es-key")
	c.Viper.Set("pg-dsn", "postgres://user:config-dsn-password@db/prism")
	c.Viper.Set("events", map[string]any{
		"webhook-secret": "nested-webhook-secret",
		"sink-nats":      "nats://user:nested-nats-password@nats:4222",
		"page-size":      100,
	})
	raw, err := json.Marshal(c.RedactedConfig())
	if err != nil {
		t.Fatal(err)
	}
	dump := string(raw)
	for _, secret := range []string{
		"config-webhook-secret",
		"config-es-key",
		"config-dsn-password",
		"nested-webhook-secret",
		"nested-nats-password",
	} {
		if strings.Contains(dump, secret) {
			t.Errorf("config dump leaked secret %q: %s", secret, dump)
		}
	}
	if !strings.Contains(dump, "100") {
		t.Errorf("config dump dropped non-secret settings: %s", dump)
	}
}
