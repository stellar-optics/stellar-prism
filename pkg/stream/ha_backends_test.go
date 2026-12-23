package stream_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// runLeaseBackendSuite runs the shared leader election contract against any
// LeaseBackend factory. Every backend must enforce mutual exclusion, monotonic
// fencing epochs, renewal extension, graceful handover, and expired-lease
// takeover.
func runLeaseBackendSuite(t *testing.T, newPair func(t *testing.T, clock stream.Clock) (stream.LeaseBackend, stream.LeaseBackend)) {
	t.Helper()

	t.Run("mutual exclusion", func(t *testing.T) {
		clock := newManualClock()
		b1, b2 := newPair(t, clock)

		e1, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b1,
			Holder:    "node-1",
			Heartbeat: 10 * time.Millisecond,
			TTL:       30 * time.Millisecond,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(1) error = %v", err)
		}
		defer func() { _ = e1.Close() }()

		e2, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b2,
			Holder:    "node-2",
			Heartbeat: 10 * time.Millisecond,
			TTL:       30 * time.Millisecond,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(2) error = %v", err)
		}
		defer func() { _ = e2.Close() }()

		ok, err := e1.Acquire(context.Background())
		if err != nil || !ok {
			t.Fatalf("e1.Acquire() = %v, %v; want true, nil", ok, err)
		}
		ok, err = e2.Acquire(context.Background())
		if err != nil {
			t.Fatalf("e2.Acquire() error = %v", err)
		}
		if ok || e2.IsLeader() {
			t.Fatal("second instance acquired lease while first held it")
		}
	})

	t.Run("failover on release advances epoch", func(t *testing.T) {
		clock := newManualClock()
		b1, b2 := newPair(t, clock)

		e1, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b1,
			Holder:    "node-1",
			Heartbeat: 10 * time.Millisecond,
			TTL:       30 * time.Millisecond,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(1) error = %v", err)
		}
		e2, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b2,
			Holder:    "node-2",
			Heartbeat: 10 * time.Millisecond,
			TTL:       30 * time.Millisecond,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(2) error = %v", err)
		}
		defer func() { _ = e2.Close() }()

		if ok, err := e1.Acquire(context.Background()); err != nil || !ok {
			t.Fatalf("e1.Acquire() = %v, %v", ok, err)
		}
		firstEpoch := e1.Epoch()
		if firstEpoch == 0 {
			t.Fatal("firstEpoch = 0, want > 0")
		}

		if err := e1.Close(); err != nil {
			t.Fatalf("e1.Close() error = %v", err)
		}
		if ok, err := e2.Acquire(context.Background()); err != nil || !ok {
			t.Fatalf("e2.Acquire() after release = %v, %v; want true, nil", ok, err)
		}
		if e2.Epoch() <= firstEpoch {
			t.Errorf("second epoch = %d, want > %d", e2.Epoch(), firstEpoch)
		}
	})

	t.Run("renew extends lease", func(t *testing.T) {
		clock := newManualClock()
		b1, _ := newPair(t, clock)

		e1, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b1,
			Holder:    "node-1",
			Heartbeat: 5 * time.Second,
			TTL:       15 * time.Second,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection() error = %v", err)
		}
		defer func() { _ = e1.Close() }()

		if ok, err := e1.Acquire(context.Background()); err != nil || !ok {
			t.Fatalf("Acquire() = %v, %v", ok, err)
		}
		before, found := e1.Record()
		if !found {
			t.Fatal("Record() returned false after Acquire")
		}

		clock.advance(2 * time.Second)
		renewed, err := e1.Renew(context.Background())
		if err != nil || !renewed {
			t.Fatalf("Renew() = %v, %v; want true, nil", renewed, err)
		}
		after, found := e1.Record()
		if !found {
			t.Fatal("Record() returned false after Renew")
		}
		if !after.ExpiresAt.After(before.ExpiresAt) {
			t.Errorf("ExpiresAt did not advance: before=%v after=%v", before.ExpiresAt, after.ExpiresAt)
		}
	})

	t.Run("expired lease takeover fences old leader", func(t *testing.T) {
		clock := newManualClock()
		b1, b2 := newPair(t, clock)

		e1, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b1,
			Holder:    "node-1",
			Heartbeat: 5 * time.Second,
			TTL:       15 * time.Second,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(1) error = %v", err)
		}
		defer func() { _ = e1.Close() }()

		e2, err := stream.NewLeaderElection(stream.LeaderElectionOptions{
			Backend:   b2,
			Holder:    "node-2",
			Heartbeat: 5 * time.Second,
			TTL:       15 * time.Second,
			Clock:     clock,
		})
		if err != nil {
			t.Fatalf("NewLeaderElection(2) error = %v", err)
		}
		defer func() { _ = e2.Close() }()

		if ok, err := e1.Acquire(context.Background()); err != nil || !ok {
			t.Fatalf("e1.Acquire() = %v, %v", ok, err)
		}
		firstEpoch := e1.Epoch()

		// Advance past TTL without renewal.
		clock.advance(20 * time.Second)

		ok, err := e2.Acquire(context.Background())
		if err != nil {
			t.Fatalf("e2.Acquire() after expiry error = %v", err)
		}
		if !ok {
			// File backend fences first and takes over after old leader releases.
			renewed, err := e1.Renew(context.Background())
			if err != nil || renewed {
				t.Fatalf("e1.Renew() after fence = %v, %v; want false, nil", renewed, err)
			}
			ok, err = e2.Acquire(context.Background())
			if err != nil || !ok {
				t.Fatalf("e2.Acquire() after fence release = %v, %v; want true, nil", ok, err)
			}
		} else {
			// Network backends (Postgres/Kubernetes) transfer immediately; old
			// leader must detect fencing on its next Renew.
			renewed, err := e1.Renew(context.Background())
			if err != nil || renewed {
				t.Fatalf("e1.Renew() after takeover = %v, %v; want false, nil", renewed, err)
			}
		}
		if e1.IsLeader() {
			t.Error("old leader still thinks it leads after being fenced")
		}
		if e2.Epoch() <= firstEpoch {
			t.Errorf("takeover epoch = %d, want > %d", e2.Epoch(), firstEpoch)
		}
	})
}

func TestFileLeaseBackendSuite(t *testing.T) {
	t.Parallel()
	runLeaseBackendSuite(t, func(t *testing.T, clock stream.Clock) (stream.LeaseBackend, stream.LeaseBackend) {
		path := filepath.Join(t.TempDir(), "prism.lock")
		b1, err := stream.NewFileLeaseBackend(path, clock)
		if err != nil {
			t.Fatalf("NewFileLeaseBackend(1) error = %v", err)
		}
		b2, err := stream.NewFileLeaseBackend(path, clock)
		if err != nil {
			t.Fatalf("NewFileLeaseBackend(2) error = %v", err)
		}
		return b1, b2
	})
}

// ---------------------------------------------------------------------------
// In-memory PostgreSQL driver for offline PGLeaseBackend tests
// ---------------------------------------------------------------------------

type fakePGLeaseRow struct {
	holder     string
	epoch      int64
	acquiredAt time.Time
	renewedAt  time.Time
	expiresAt  time.Time
}

type fakePGLeaseDB struct {
	mu   sync.Mutex
	rows map[string]fakePGLeaseRow
}

var (
	fakePGLeaseDriversMu sync.Mutex
	fakePGLeaseDriverSeq atomic.Uint64
	fakePGLeaseDBs       = map[string]*fakePGLeaseDB{}
)

type fakePGLeaseDriver struct{ key string }

func (d fakePGLeaseDriver) Open(_ string) (driver.Conn, error) {
	fakePGLeaseDriversMu.Lock()
	db := fakePGLeaseDBs[d.key]
	fakePGLeaseDriversMu.Unlock()
	return &fakePGLeaseConn{db: db}, nil
}

type fakePGLeaseConn struct{ db *fakePGLeaseDB }

func (c *fakePGLeaseConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (c *fakePGLeaseConn) Close() error              { return nil }
func (c *fakePGLeaseConn) Begin() (driver.Tx, error) { return nil, errors.New("not implemented") }

func (c *fakePGLeaseConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()

	q := strings.TrimSpace(query)
	switch {
	case strings.HasPrefix(q, "CREATE TABLE"):
		return driver.RowsAffected(0), nil
	case strings.HasPrefix(q, "INSERT INTO"):
		name := args[0].Value.(string)
		if _, exists := c.db.rows[name]; exists {
			return driver.RowsAffected(0), nil
		}
		c.db.rows[name] = fakePGLeaseRow{
			holder:     args[1].Value.(string),
			epoch:      1,
			acquiredAt: args[2].Value.(time.Time),
			renewedAt:  args[2].Value.(time.Time),
			expiresAt:  args[3].Value.(time.Time),
		}
		return driver.RowsAffected(1), nil
	case strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "SET expires_at = $4"):
		name := args[0].Value.(string)
		holder := args[1].Value.(string)
		epoch := args[2].Value.(int64)
		now := args[3].Value.(time.Time)
		row, ok := c.db.rows[name]
		if !ok || row.holder != holder || row.epoch != epoch {
			return driver.RowsAffected(0), nil
		}
		row.expiresAt = now
		c.db.rows[name] = row
		return driver.RowsAffected(1), nil
	default:
		return nil, fmt.Errorf("unexpected exec query: %s", q)
	}
}

func (c *fakePGLeaseConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()

	q := strings.TrimSpace(query)
	switch {
	case strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "epoch = epoch + 1"):
		name := args[0].Value.(string)
		holder := args[1].Value.(string)
		now := args[2].Value.(time.Time)
		expiresAt := args[3].Value.(time.Time)
		row, ok := c.db.rows[name]
		if !ok || row.expiresAt.After(now) {
			return &fakePGLeaseRows{}, nil
		}
		row.holder = holder
		row.epoch++
		row.acquiredAt = now
		row.renewedAt = now
		row.expiresAt = expiresAt
		c.db.rows[name] = row
		return &fakePGLeaseRows{rows: [][]driver.Value{{row.holder, row.epoch, row.acquiredAt, row.renewedAt, row.expiresAt}}}, nil
	case strings.HasPrefix(q, "UPDATE") && strings.Contains(q, "SET renewed_at = $4"):
		name := args[0].Value.(string)
		holder := args[1].Value.(string)
		epoch := args[2].Value.(int64)
		now := args[3].Value.(time.Time)
		expiresAt := args[4].Value.(time.Time)
		row, ok := c.db.rows[name]
		if !ok || row.holder != holder || row.epoch != epoch || !row.expiresAt.After(now) {
			return &fakePGLeaseRows{}, nil
		}
		row.renewedAt = now
		row.expiresAt = expiresAt
		c.db.rows[name] = row
		return &fakePGLeaseRows{rows: [][]driver.Value{{row.holder, row.epoch, row.acquiredAt, row.renewedAt, row.expiresAt}}}, nil
	case strings.HasPrefix(q, "SELECT holder, epoch"):
		name := args[0].Value.(string)
		row, ok := c.db.rows[name]
		if !ok {
			return &fakePGLeaseRows{}, nil
		}
		return &fakePGLeaseRows{rows: [][]driver.Value{{row.holder, row.epoch, row.acquiredAt, row.renewedAt, row.expiresAt}}}, nil
	default:
		return nil, fmt.Errorf("unexpected query: %s", q)
	}
}

type fakePGLeaseRows struct {
	rows [][]driver.Value
	idx  int
}

func (r *fakePGLeaseRows) Columns() []string {
	return []string{"holder", "epoch", "acquired_at", "renewed_at", "expires_at"}
}
func (r *fakePGLeaseRows) Close() error { return nil }
func (r *fakePGLeaseRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func openFakePGLeaseDB(t *testing.T) *sql.DB {
	t.Helper()
	key := fmt.Sprintf("fake_pg_lease_%d", fakePGLeaseDriverSeq.Add(1))
	fakePGLeaseDriversMu.Lock()
	fakePGLeaseDBs[key] = &fakePGLeaseDB{rows: map[string]fakePGLeaseRow{}}
	fakePGLeaseDriversMu.Unlock()
	sql.Register(key, fakePGLeaseDriver{key: key})
	db, err := sql.Open(key, "")
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPGLeaseBackendSuite(t *testing.T) {
	t.Parallel()
	runLeaseBackendSuite(t, func(t *testing.T, clock stream.Clock) (stream.LeaseBackend, stream.LeaseBackend) {
		db := openFakePGLeaseDB(t)
		b1, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Name: "test-lease", Clock: clock})
		if err != nil {
			t.Fatalf("NewPGLeaseBackend(1) error = %v", err)
		}
		if err := b1.EnsureSchema(context.Background()); err != nil {
			t.Fatalf("EnsureSchema() error = %v", err)
		}
		b2, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Name: "test-lease", Clock: clock})
		if err != nil {
			t.Fatalf("NewPGLeaseBackend(2) error = %v", err)
		}
		return b1, b2
	})
}

func TestPGLeaseBackendValidation(t *testing.T) {
	t.Parallel()
	db := openFakePGLeaseDB(t)
	if _, err := stream.NewPGLeaseBackend(nil, stream.PGLeaseConfig{}); err == nil {
		t.Error("expected error for nil *sql.DB")
	}
	if _, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Table: "bad; DROP TABLE x"}); err == nil {
		t.Error("expected error for invalid SQL table identifier")
	}
	if _, err := stream.NewPGLeaseBackend(db, stream.PGLeaseConfig{Table: strings.Repeat("a", 64)}); err == nil {
		t.Error("expected error for >63-byte table identifier")
	}
}

// ---------------------------------------------------------------------------
// Offline Kubernetes coordination.k8s.io/v1 Lease API server for tests
// ---------------------------------------------------------------------------

type fakeK8sLeaseServer struct {
	mu      sync.Mutex
	leases  map[string]map[string]any
	version int
}

func newFakeK8sLeaseServer(t *testing.T) *httptest.Server {
	t.Helper()
	s := &fakeK8sLeaseServer{leases: map[string]map[string]any{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()

		const prefix = "/apis/coordination.k8s.io/v1/namespaces/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)
		parts := strings.Split(rest, "/")
		if len(parts) < 2 || parts[1] != "leases" {
			http.NotFound(w, r)
			return
		}
		ns := parts[0]

		switch r.Method {
		case http.MethodGet:
			if len(parts) != 3 {
				http.NotFound(w, r)
				return
			}
			key := ns + "/" + parts[2]
			obj, ok := s.leases[key]
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(obj)

		case http.MethodPost:
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			meta := obj["metadata"].(map[string]any)
			name := meta["name"].(string)
			key := ns + "/" + name
			if _, exists := s.leases[key]; exists {
				http.Error(w, "already exists", http.StatusConflict)
				return
			}
			s.version++
			meta["resourceVersion"] = strconv.Itoa(s.version)
			s.leases[key] = obj
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)

		case http.MethodPut:
			if len(parts) != 3 {
				http.NotFound(w, r)
				return
			}
			key := ns + "/" + parts[2]
			cur, ok := s.leases[key]
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			curRV := cur["metadata"].(map[string]any)["resourceVersion"].(string)
			reqMeta := obj["metadata"].(map[string]any)
			if reqMeta["resourceVersion"] != curRV {
				http.Error(w, "resourceVersion conflict", http.StatusConflict)
				return
			}
			s.version++
			reqMeta["resourceVersion"] = strconv.Itoa(s.version)
			s.leases[key] = obj
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(obj)

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestK8sLeaseBackendSuite(t *testing.T) {
	runLeaseBackendSuite(t, func(t *testing.T, clock stream.Clock) (stream.LeaseBackend, stream.LeaseBackend) {
		srv := newFakeK8sLeaseServer(t)
		cfg := stream.K8sLeaseConfig{
			Name:       "prism-leader",
			Namespace:  "default",
			APIServer:  srv.URL,
			Token:      "test-token",
			HTTPClient: srv.Client(),
			Clock:      clock,
		}
		b1, err := stream.NewK8sLeaseBackend(cfg)
		if err != nil {
			t.Fatalf("NewK8sLeaseBackend(1) error = %v", err)
		}
		b2, err := stream.NewK8sLeaseBackend(cfg)
		if err != nil {
			t.Fatalf("NewK8sLeaseBackend(2) error = %v", err)
		}
		return b1, b2
	})
}

func TestK8sLeaseBackendRequiresAPIServer(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, err := stream.NewK8sLeaseBackend(stream.K8sLeaseConfig{}); err == nil {
		t.Fatal("expected error when APIServer and in-cluster env vars are unset")
	}
}

func TestK8sLeaseBackendReloadsTokenOn401(t *testing.T) {
	clock := newManualClock()

	// Lease state (minimal, single lease).
	type leaseState struct {
		obj map[string]any
		rv  int
	}
	var stMu sync.Mutex
	st := leaseState{}

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token-old\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	var mu sync.Mutex
	currentToken := "token-old"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		want := currentToken
		mu.Unlock()
		if got := r.Header.Get("Authorization"); got != "Bearer "+want {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		stMu.Lock()
		defer stMu.Unlock()

		const prefix = "/apis/coordination.k8s.io/v1/namespaces/"
		if !strings.HasPrefix(r.URL.Path, prefix) {
			http.NotFound(w, r)
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, prefix)
		parts := strings.Split(rest, "/")
		if len(parts) < 2 || parts[1] != "leases" {
			http.NotFound(w, r)
			return
		}
		ns := parts[0]
		name := ""
		if len(parts) == 3 {
			name = parts[2]
		}
		key := ns + "/" + name

		switch r.Method {
		case http.MethodGet:
			if name == "" || st.obj == nil {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(st.obj)
		case http.MethodPost:
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if st.obj != nil {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			st.rv++
			obj["metadata"].(map[string]any)["resourceVersion"] = fmt.Sprintf("%d", st.rv)
			st.obj = obj
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(obj)
		case http.MethodPut:
			if name == "" {
				http.NotFound(w, r)
				return
			}
			var obj map[string]any
			if err := json.NewDecoder(r.Body).Decode(&obj); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if st.obj == nil {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			curRV := st.obj["metadata"].(map[string]any)["resourceVersion"].(string)
			if obj["metadata"].(map[string]any)["resourceVersion"] != curRV {
				http.Error(w, "conflict", http.StatusConflict)
				return
			}
			st.rv++
			obj["metadata"].(map[string]any)["resourceVersion"] = fmt.Sprintf("%d", st.rv)
			st.obj = obj
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(obj)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		_ = key
	}))
	defer srv.Close()

	b, err := stream.NewK8sLeaseBackend(stream.K8sLeaseConfig{
		Name:       "prism-leader",
		Namespace:  "default",
		APIServer:  srv.URL,
		TokenFile:  tokenFile,
		HTTPClient: srv.Client(),
		Clock:      clock,
	})
	if err != nil {
		t.Fatalf("NewK8sLeaseBackend() error = %v", err)
	}

	rec, ok, err := b.Acquire(context.Background(), "node-1", 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("Acquire() = (%+v,%v,%v), want ok", rec, ok, err)
	}

	// Rotate token on disk and make server require the new token.
	if err := os.WriteFile(tokenFile, []byte("token-new\n"), 0o600); err != nil {
		t.Fatalf("rotate token: %v", err)
	}
	mu.Lock()
	currentToken = "token-new"
	mu.Unlock()

	rec2, ok, err := b.Renew(context.Background(), "node-1", rec.Epoch, 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("Renew() after token rotation = (%+v,%v,%v), want success after reload", rec2, ok, err)
	}
	if rec2.Epoch != rec.Epoch {
		t.Fatalf("epoch changed on renew: got %d want %d", rec2.Epoch, rec.Epoch)
	}

	// Server now requires a newer token that is NOT on disk -> reload happens but
	// request still unauthorized, so we get a clear error.
	mu.Lock()
	currentToken = "token-newer"
	mu.Unlock()
	_, _, err = b.Renew(context.Background(), "node-1", rec.Epoch, 30*time.Second)
	if err == nil {
		t.Fatal("expected error when rotated token is still invalid")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "unauthorized") && !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected unauthorized/401 error, got: %v", err)
	}
}
