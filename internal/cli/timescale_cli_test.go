package cli

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/stellar-optics/stellar-prism/internal/fakerpc"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
)

type fakeTimescaleDB struct {
	mu    sync.Mutex
	table string
	rows  [][]any
}

func (db *fakeTimescaleDB) Exec(context.Context, string) error { return nil }

func (db *fakeTimescaleDB) CopyRows(_ context.Context, table string, _ []string, rows [][]any) (int64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.table = table
	db.rows = append(db.rows, rows...)
	return int64(len(rows)), nil
}

func (db *fakeTimescaleDB) count() (string, int) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.table, len(db.rows)
}

func withFakeTimescale(t *testing.T, db *fakeTimescaleDB) {
	t.Helper()
	prev := newTimescaleSink
	newTimescaleSink = func(ctx context.Context, _ string, cfg sink.TimescaleConfig) (*sink.Timescale, error) {
		cfg.NoHypertable = true
		return sink.NewTimescaleWithDatabase(ctx, db, cfg)
	}
	t.Cleanup(func() { newTimescaleSink = prev })
}

func TestEventsCommandTimescaleSinkWritesRows(t *testing.T) {
	srv := fakerpc.NewServer(fakerpc.MakeEvents(100, 3), fakerpc.WithPageLimit(10))
	withFake(t, srv)

	db := &fakeTimescaleDB{}
	withFakeTimescale(t, db)

	_, _, err := run(t,
		"events", "--from", "100",
		"--timescale-dsn", "postgres://prism:secret@127.0.0.1:5432/prism",
		"--timescale-table", "custom_events",
		"--timescale-batch-size", "2",
		"--timescale-flush-interval", "100ms",
	)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	table, n := db.count()
	if table != "custom_events" {
		t.Errorf("table = %q, want %q", table, "custom_events")
	}
	if n != 3 {
		t.Errorf("rows copied = %d, want 3", n)
	}
}

func TestEventsCommandTimescaleDSNFromEnv(t *testing.T) {
	srv := fakerpc.NewServer(fakerpc.MakeEvents(200, 2), fakerpc.WithPageLimit(10))
	withFake(t, srv)

	db := &fakeTimescaleDB{}
	withFakeTimescale(t, db)
	t.Setenv(timescaleDSNEnvVar, "postgres://prism:envsecret@127.0.0.1:5432/prism")

	_, _, err := run(t, "events", "--from", "200")
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	_, n := db.count()
	if n != 2 {
		t.Errorf("rows copied = %d, want 2", n)
	}
}

func TestEventsCommandDryRunListsTimescaleSink(t *testing.T) {
	srv := fakerpc.NewServer(fakerpc.MakeEvents(300, 1), fakerpc.WithPageLimit(10))
	withFake(t, srv)

	db := &fakeTimescaleDB{}
	withFakeTimescale(t, db)

	stdout, _, err := run(t,
		"events", "--from", "300", "--dry-run",
		"--timescale-dsn", "postgres://prism:supersecretpw@127.0.0.1:5432/prism",
	)
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if !strings.Contains(stdout, "timescaledb") {
		t.Errorf("--dry-run output does not list timescaledb sink:\n%s", stdout)
	}
	if strings.Contains(stdout, "supersecretpw") {
		t.Errorf("--dry-run output leaked TimescaleDB password:\n%s", stdout)
	}
}

func TestRootHelpTimescaleExampleFlagExists(t *testing.T) {
	root, _ := newRootCmdWithProfiler(nil, nil, nil)
	if !strings.Contains(root.Example, "--timescale-dsn") {
		t.Fatal("root Example no longer mentions --timescale-dsn")
	}
	for _, sub := range []string{"events", "ledgers", "transactions"} {
		cmd, _, err := root.Find([]string{sub})
		if err != nil {
			t.Fatalf("Find(%q) error = %v", sub, err)
		}
		for _, flagName := range []string{
			"timescale-dsn",
			"timescale-dsn-file",
			"timescale-table",
			"timescale-batch-size",
			"timescale-flush-interval",
		} {
			if cmd.Flags().Lookup(flagName) == nil {
				t.Errorf("command %q is missing flag --%s", sub, flagName)
			}
		}
	}
}
