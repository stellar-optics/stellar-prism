package cli

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

func TestEventsCommandSQLiteSinkWritesRecords(t *testing.T) {
	srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 3), fakerpc.WithPageLimit(10))
	withFake(t, srv)
	path := filepath.Join(t.TempDir(), "analytics.db")

	_, _, err := run(t,
		"events", "--from", "100",
		"--sink-sqlite", path,
		"--sink-sqlite-flush-interval", "10ms",
	)
	if err != nil {
		t.Fatalf("events with sqlite sink error = %v", err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM prism_records`).Scan(&count); err != nil {
		t.Fatalf("querying sqlite rows: %v", err)
	}
	if count != 3 {
		t.Errorf("sqlite rows = %d, want 3", count)
	}
	var version int
	if err := db.QueryRow(`SELECT max(version) FROM prism_schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if version != sink.SQLiteSchemaVersion {
		t.Errorf("schema version = %d, want %d", version, sink.SQLiteSchemaVersion)
	}
}

func TestSinkFlagsValidateNewOptions(t *testing.T) {
	t.Setenv(azureConnStringEnvVar, "")
	t.Setenv(azureClientSecretEnvVar, "")
	t.Setenv(timescaleDSNEnvVar, "")
	tests := []struct {
		name string
		sf   sinkFlags
		want string
	}{
		{
			name: "webhook backoff order",
			sf:   sinkFlags{webhookRequestTimeout: time.Second, webhookInitialBackoff: 2 * time.Second, webhookMaxBackoff: time.Second},
			want: "webhook-initial-backoff",
		},
		{
			name: "azure auth without destination",
			sf:   sinkFlags{azureConnectionString: "Endpoint=sb://example/;SharedAccessKeyName=k;SharedAccessKey=v"},
			want: "require --sink-azure-event-hub",
		},
		{
			name: "azure destination without auth",
			sf:   sinkFlags{azureServiceBusQueue: "work"},
			want: "sink-azure-namespace",
		},
		{
			name: "azure managed identity client id requires flag",
			sf:   sinkFlags{azureEventHubName: "events", azureNamespace: "ns.servicebus.windows.net", azureManagedIdentityID: "id"},
			want: "requires --sink-azure-managed-identity",
		},
		{
			name: "sqlite blank path",
			sf:   sinkFlags{sqlitePath: "   "},
			want: "sink-sqlite",
		},
		{
			name: "sqlite negative batch",
			sf:   sinkFlags{sqliteBatchSize: -1},
			want: "sink-sqlite-batch-size",
		},
		{
			name: "transactional cursor without dsn",
			sf:   sinkFlags{timescaleTransactional: true, timescaleCursorTable: sink.DefaultTimescaleTable},
			want: "timescale-transactional-cursor",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.sf.validate(nil)
			if err == nil {
				t.Fatalf("validate() error = nil, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("validate() error = %q, want substring %q", err, tc.want)
			}
		})
	}
}

func TestStreamingCommandsRegisterNewSinkFlags(t *testing.T) {
	root, _ := newRootCmdWithProfiler(nil, nil, nil)
	for _, sub := range []string{"events", "ledgers", "transactions"} {
		cmd, _, err := root.Find([]string{sub})
		if err != nil {
			t.Fatalf("Find(%q) error = %v", sub, err)
		}
		for _, flagName := range []string{
			"sink-sqlite", "sink-sqlite-table",
			"sink-azure-event-hub", "sink-azure-namespace", "sink-azure-connection-string",
			"sink-azure-servicebus-queue", "sink-azure-servicebus-topic",
			"sink-azure-managed-identity", "sink-azure-client-secret",
			"timescale-transactional-cursor", "timescale-cursor-table",
			"webhook-request-timeout", "webhook-initial-backoff", "webhook-max-backoff",
		} {
			if cmd.Flags().Lookup(flagName) == nil {
				t.Errorf("command %q is missing flag --%s", sub, flagName)
			}
		}
	}
}
