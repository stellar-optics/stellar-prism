package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

func TestEventsCommandAlertTelegramDispatchesMessage(t *testing.T) {
	events := fakerpc.MakeEvents(100, 2)
	srv := fakerpc.NewServer(events, fakerpc.WithPageLimit(10))
	withFake(t, srv)

	var (
		mu       sync.Mutex
		received []map[string]any
	)
	tgServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err == nil {
			mu.Lock()
			received = append(received, payload)
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer tgServer.Close()

	_, _, err := run(t,
		"events", "--from", "100",
		"--alert-rule", "name=HighLedger,severity=critical,expr=ledger >= 100,description=Ledger threshold crossed",
		"--alert-telegram-token", "12345:secret-token",
		"--alert-telegram-chat-id", "-100999888",
		"--alert-telegram-endpoint", tgServer.URL,
	)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 {
		t.Fatalf("Telegram received %d messages, want 2", len(received))
	}
	if got := received[0]["chat_id"]; got != "-100999888" {
		t.Errorf("chat_id = %v, want -100999888", got)
	}
	text, _ := received[0]["text"].(string)
	if !strings.Contains(text, "HighLedger") || !strings.Contains(text, "CRITICAL") {
		t.Errorf("Telegram message text = %q, want rule name and severity", text)
	}
}

func TestEventsCommandAlertPagerDutyCarriesDedupKey(t *testing.T) {
	events := fakerpc.MakeEvents(500, 1)
	srv := fakerpc.NewServer(events, fakerpc.WithPageLimit(10))
	withFake(t, srv)

	var (
		mu       sync.Mutex
		received []sink.PagerDutyPayload
	)
	pdServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var payload sink.PagerDutyPayload
		if err := json.Unmarshal(body, &payload); err == nil {
			mu.Lock()
			received = append(received, payload)
			mu.Unlock()
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer pdServer.Close()

	_, _, err := run(t,
		"events", "--from", "500",
		"--alert-rule", "name=ContractAlert,severity=critical,expr=ledger == 500",
		"--alert-pagerduty-routing-key", "pd-routing-key-123",
		"--alert-pagerduty-endpoint", pdServer.URL,
	)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("PagerDuty received %d payloads, want 1", len(received))
	}
	got := received[0]
	if got.RoutingKey != "pd-routing-key-123" {
		t.Errorf("RoutingKey = %q, want pd-routing-key-123", got.RoutingKey)
	}
	if got.EventAction != "trigger" {
		t.Errorf("EventAction = %q, want trigger", got.EventAction)
	}
	if got.Payload.Severity != "critical" {
		t.Errorf("Severity = %q, want critical", got.Payload.Severity)
	}
	wantDedup := fmt.Sprintf("ContractAlert-%s-%d", events[0].TransactionHash, 0)
	if got.DedupKey != wantDedup {
		t.Errorf("DedupKey = %q, want %q", got.DedupKey, wantDedup)
	}
}

func TestEventsCommandAlertDeliveryFailureReportedOnStderr(t *testing.T) {
	events := fakerpc.MakeEvents(600, 1)
	srv := fakerpc.NewServer(events, fakerpc.WithPageLimit(10))
	withFake(t, srv)

	tgServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"ok":false,"description":"bad request"}`))
	}))
	defer tgServer.Close()

	_, stderr, err := run(t,
		"events", "--from", "600",
		"--alert-rule", "name=FailRule,severity=error,expr=ledger == 600",
		"--alert-telegram-token", "12345:secret",
		"--alert-telegram-chat-id", "-100999",
		"--alert-telegram-endpoint", tgServer.URL,
	)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if !strings.Contains(stderr, "alert delivery failed") {
		t.Errorf("stderr = %q, want alert delivery failure message", stderr)
	}
}

func TestEventsCommandAlertInvalidRulesFailAtStartup(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "unknown rule key",
			args:    []string{"events", "--from", "100", "--alert-rule", "name=R1,bogus=1,expr=ledger > 0"},
			wantErr: "unknown alert rule key",
		},
		{
			name:    "missing name",
			args:    []string{"events", "--from", "100", "--alert-rule", "severity=critical,expr=ledger > 0"},
			wantErr: `missing required key "name"`,
		},
		{
			name:    "missing expr",
			args:    []string{"events", "--from", "100", "--alert-rule", "name=R1,severity=critical"},
			wantErr: `missing required key "expr"`,
		},
		{
			name:    "invalid severity",
			args:    []string{"events", "--from", "100", "--alert-rule", "name=R1,severity=banana,expr=ledger > 0"},
			wantErr: "invalid alert rule severity",
		},
		{
			name:    "invalid expression syntax",
			args:    []string{"events", "--from", "100", "--alert-rule", "name=R1,severity=info,expr=ledger ==="},
			wantErr: "compiling alert rule",
		},
		{
			name:    "telegram token without chat id",
			args:    []string{"events", "--from", "100", "--alert-telegram-token", "tok"},
			wantErr: "--alert-telegram-token requires --alert-telegram-chat-id",
		},
		{
			name:    "telegram chat id without token",
			args:    []string{"events", "--from", "100", "--alert-telegram-chat-id", "-1001"},
			wantErr: "--alert-telegram-chat-id requires --alert-telegram-token",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			withFake(t, fakerpc.NewServer(nil))
			_, _, err := run(t, tc.args...)
			if err == nil {
				t.Fatalf("Execute(%v) error = nil, want %q", tc.args, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Execute(%v) error = %q, want substring %q", tc.args, err.Error(), tc.wantErr)
			}
		})
	}
}

// TestDocsMentionedFlagsAreRegistered verifies that every --flag used in
// documented `prism <cmd> ...` invocations in docs/guides/alerting_rules_and_webhooks.md
// is actually registered on the corresponding cobra command.
func TestDocsMentionedFlagsAreRegistered(t *testing.T) {
	t.Parallel()

	root, _ := newRootCmdWithProfiler(nil, nil, nil)
	allFlags := collectAllFlags(root)

	guidePath := filepath.Join("..", "..", "docs", "guides", "alerting_rules_and_webhooks.md")
	data, err := os.ReadFile(guidePath)
	if err != nil {
		t.Fatalf("reading %s: %v", guidePath, err)
	}

	flagRe := regexp.MustCompile(`--([a-z][a-z0-9-]+)`)
	matches := flagRe.FindAllStringSubmatch(string(data), -1)
	if len(matches) == 0 {
		t.Fatalf("no --flags found in %s", guidePath)
	}
	for _, m := range matches {
		name := m[1]
		if !allFlags[name] {
			t.Errorf("%s mentions unregistered prism flag --%s", guidePath, name)
		}
	}
}

func collectAllFlags(cmd *cobra.Command) map[string]bool {
	out := make(map[string]bool)
	var walk func(*cobra.Command)
	walk = func(c *cobra.Command) {
		c.Flags().VisitAll(func(f *pflag.Flag) {
			out[f.Name] = true
		})
		c.PersistentFlags().VisitAll(func(f *pflag.Flag) {
			out[f.Name] = true
		})
		for _, sub := range c.Commands() {
			walk(sub)
		}
	}
	walk(cmd)
	return out
}
