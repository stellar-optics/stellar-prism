//go:build integration

package stream_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestPGLeaseBackendIntegration(t *testing.T) {
	dsn := os.Getenv("PRISM_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("PRISM_TEST_PG_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	defer func() { _ = db.Close() }()

	runLeaseBackendSuite(t, func(t *testing.T, clock stream.Clock) (stream.LeaseBackend, stream.LeaseBackend) {
		name := "prism-it-" + t.Name()
		b1, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Name: name, Clock: clock})
		if err != nil {
			t.Fatalf("NewPGLeaseBackend(1) error = %v", err)
		}
		if err := b1.EnsureSchema(context.Background()); err != nil {
			t.Fatalf("EnsureSchema() error = %v", err)
		}
		b2, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Name: name, Clock: clock})
		if err != nil {
			t.Fatalf("NewPGLeaseBackend(2) error = %v", err)
		}
		return b1, b2
	})
}
