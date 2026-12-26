package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	redisstate "github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// writeSharedState saves one position per stream ID into a shared file.
func writeSharedState(t *testing.T, path string, ids ...string) {
	t.Helper()
	for i, id := range ids {
		sf, err := stream.OpenStateFileWithOptions(path, stream.StateFileOptions{StreamID: id})
		if err != nil {
			t.Fatal(err)
		}
		if err := sf.Save(stream.State{
			Source: "events", Ledger: uint32(100 + i), PagingToken: "cursor-" + id, LastID: "last-" + id,
			DedupWindow: []string{"event:id:" + id},
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// writeJournal writes a plaintext cursor journal.
func writeJournal(t *testing.T, path string, entries ...stream.CursorMetadata) {
	t.Helper()
	store, err := stream.NewFileMetadataStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Replace(context.Background(), entries); err != nil {
		t.Fatal(err)
	}
}

func cp(key string, ledger uint32) stream.CursorMetadata {
	return stream.CursorMetadata{Key: key, Cursor: key + "-cursor", Ledger: ledger, RecordedAt: time.Unix(1700000000+int64(ledger), 0).UTC()}
}

func TestStateCommandSelectsExactlyOneBackend(t *testing.T) {
	_, _, err := run(t, "state", "inspect")
	if err == nil || !strings.Contains(err.Error(), "select a backend") {
		t.Fatalf("no backend: error = %v", err)
	}
	_, _, err = run(t, "state", "inspect", "--state-file", "x.json", "--k8s-lease", "prism-leader")
	if err == nil || !strings.Contains(err.Error(), "exactly one backend") {
		t.Fatalf("two backends: error = %v", err)
	}
}

func TestStateInspectSharedStateFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prism.state.json")
	writeSharedState(t, path, "events/a", "events/b")

	stdout, _, err := run(t, "state", "inspect", "--state-file", path)
	if err != nil {
		t.Fatalf("inspect error = %v", err)
	}
	for _, want := range []string{"shared state", "events/a", "events/b", "cursor-events/b", "101"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("inspect output missing %q\n%s", want, stdout)
		}
	}

	stdout, _, err = run(t, "state", "inspect", "--state-file", path, "--json")
	if err != nil {
		t.Fatalf("inspect --json error = %v", err)
	}
	var sum stateSummary
	if err := json.Unmarshal([]byte(stdout), &sum); err != nil {
		t.Fatalf("inspect --json is not JSON: %v\n%s", err, stdout)
	}
	if sum.Kind != "state" || !sum.Partitioned || len(sum.Streams) != 2 || sum.Streams[0].DedupWindow != 1 {
		t.Errorf("summary = %+v, want two streams of a shared state file", sum)
	}
}

func TestStateVerifyStateFile(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	writeSharedState(t, good, "events/a")
	stdout, _, err := run(t, "state", "verify", "--state-file", good)
	if err != nil || !strings.Contains(stdout, "ok: state file") {
		t.Fatalf("verify good file: %v\n%s", err, stdout)
	}

	// Hand-damaged: a stream with no source, a ledger without a cursor,
	// history that runs backwards in time, a repeated fingerprint.
	bad := filepath.Join(dir, "bad.json")
	doc := `{"version":2,"streams":{
	  "events/a":{"version":1,"source":"","ledger":5,"paging_token":"","last_id":"","updated_at":"2026-01-01T00:00:00Z",
	    "history":[{"ledger":5,"recorded_at":"2026-01-02T00:00:00Z"},{"ledger":6,"recorded_at":"2026-01-01T00:00:00Z"}],
	    "dedup_window":["k","k"]}}}`
	if err := os.WriteFile(bad, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout, _, err = run(t, "state", "verify", "--state-file", bad)
	if err == nil || !strings.Contains(err.Error(), "verification found 4 error(s)") {
		t.Fatalf("verify damaged file: error = %v\n%s", err, stdout)
	}
	for _, want := range []string{"no source", "without a cursor", "recorded before", `holds "k" twice`} {
		if !strings.Contains(stdout, want) {
			t.Errorf("verify output missing %q\n%s", want, stdout)
		}
	}
}

func TestStateExportImportRoundTrip(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source.json")
	writeSharedState(t, source, "events/a", "events/b")
	exportPath := filepath.Join(dir, "export.json")
	if _, _, err := run(t, "state", "export", "--state-file", source, "-o", exportPath); err != nil {
		t.Fatalf("export error = %v", err)
	}
	if info, err := os.Stat(exportPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("export file mode = %v, %v; want 0600", info, err)
	}

	target := filepath.Join(dir, "restored.json")
	// Without --yes nothing happens.
	if _, _, err := run(t, "state", "import", exportPath, "--state-file", target); err == nil || !strings.Contains(err.Error(), "without --yes") {
		t.Fatalf("import without --yes: error = %v", err)
	}
	// --dry-run previews and changes nothing.
	stdout, _, err := run(t, "state", "import", exportPath, "--state-file", target, "--dry-run")
	if err != nil || !strings.Contains(stdout, "plan: replace nothing") || !strings.Contains(stdout, "dry run") {
		t.Fatalf("import --dry-run: %v\n%s", err, stdout)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the dry run created %s", target)
	}
	if _, _, err := run(t, "state", "import", exportPath, "--state-file", target, "--yes"); err != nil {
		t.Fatalf("import --yes error = %v", err)
	}

	want, err := stream.ReadStateDocument(source)
	if err != nil {
		t.Fatal(err)
	}
	got, err := stream.ReadStateDocument(target)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.StreamIDs(), want.StreamIDs()) {
		t.Fatalf("restored streams %v, want %v", got.StreamIDs(), want.StreamIDs())
	}
	for id, st := range want.Streams {
		r := got.Streams[id]
		if r.PagingToken != st.PagingToken || r.LastID != st.LastID || !reflect.DeepEqual(r.DedupWindow, st.DedupWindow) {
			t.Errorf("stream %s restored as %+v, want %+v", id, r, st)
		}
	}

	// A journal export does not go into a state file.
	journal := filepath.Join(dir, "cursors.jsonl")
	writeJournal(t, journal, cp("a", 1))
	journalExport := filepath.Join(dir, "journal.json")
	if _, _, err := run(t, "state", "export", "--state-file", journal, "-o", journalExport); err != nil {
		t.Fatal(err)
	}
	if _, _, err := run(t, "state", "import", journalExport, "--state-file", source, "--yes"); err == nil || !strings.Contains(err.Error(), "cannot import a journal export") {
		t.Fatalf("cross-kind import: error = %v", err)
	}
}

func TestStateResetStateFileStream(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "prism.state.json")
	writeSharedState(t, path, "events/a", "events/b")

	if _, _, err := run(t, "state", "reset", "--state-file", path, "--yes"); err == nil || !strings.Contains(err.Error(), "--stream-id (repeatable) or --all") {
		t.Fatalf("reset without a selection: error = %v", err)
	}
	if _, _, err := run(t, "state", "reset", "--state-file", path, "--stream-id", "events/zzz", "--yes"); err == nil || !strings.Contains(err.Error(), "has no stream") {
		t.Fatalf("reset of an unknown stream: error = %v", err)
	}
	stdout, _, err := run(t, "state", "reset", "--state-file", path, "--stream-id", "events/a", "--yes")
	if err != nil {
		t.Fatalf("reset error = %v", err)
	}
	doc, err := stream.ReadStateDocument(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(doc.StreamIDs(), []string{"events/b"}) {
		t.Errorf("streams after reset = %v, want only events/b", doc.StreamIDs())
	}
	if !strings.Contains(stdout, "backup: "+path+".backup-") {
		t.Fatalf("reset output does not name a backup\n%s", stdout)
	}
	backups, _ := filepath.Glob(path + ".backup-*")
	if len(backups) != 1 {
		t.Fatalf("backups = %v, want one", backups)
	}
	if saved, err := stream.ReadStateDocument(backups[0]); err != nil || len(saved.Streams) != 2 {
		t.Errorf("backup holds %v, %v; want the two streams from before the reset", saved.StreamIDs(), err)
	}
}

func TestStateJournalVerifyAndReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cursors.jsonl")
	writeJournal(t, path, cp("a", 1), cp("b", 2), cp("a", 3))
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"key":"a","cur` + "\n")
	_ = f.Close()

	stdout, _, err := run(t, "state", "verify", "--state-file", path)
	if err != nil {
		t.Fatalf("verify: a cut-short line is a warning, not an error: %v\n%s", err, stdout)
	}
	if !strings.Contains(stdout, "warning: line 4") || !strings.Contains(stdout, "ok: state file") {
		t.Errorf("verify output = %s", stdout)
	}

	if _, _, err := run(t, "state", "reset", "--state-file", path, "--key", "a", "--yes", "--no-backup"); err != nil {
		t.Fatalf("reset --key error = %v", err)
	}
	store, err := stream.NewFileMetadataStore(path)
	if err != nil {
		t.Fatal(err)
	}
	left, err := store.All(context.Background())
	if err != nil || len(left) != 1 || left[0].Key != "b" {
		t.Fatalf("journal after reset = %v, %v; want only key b", left, err)
	}
	if backups, _ := filepath.Glob(path + ".backup-*"); len(backups) != 0 {
		t.Errorf("--no-backup left %v", backups)
	}
}

func TestStateEncryptedJournalRekey(t *testing.T) {
	t.Setenv("PRISM_TEST_OLD_KEY", "old passphrase")
	t.Setenv("PRISM_TEST_NEW_KEY", "new passphrase")
	t.Setenv("PRISM_STATE_KEY", "")

	path := filepath.Join(t.TempDir(), "cursors.enc")
	enc, err := stream.NewEncryptedStateStore(path, &stream.PassphraseKeySource{Passphrase: "old passphrase", Iterations: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.Replace(context.Background(), []stream.CursorMetadata{cp("a", 1), cp("b", 2)}); err != nil {
		t.Fatal(err)
	}

	if _, _, err := run(t, "state", "inspect", "--state-file", path); err == nil || !strings.Contains(err.Error(), "is encrypted") {
		t.Fatalf("inspect without a key: error = %v", err)
	}
	stdout, _, err := run(t, "state", "verify", "--state-file", path, "--state-passphrase-env", "PRISM_TEST_NEW_KEY")
	if err == nil || !strings.Contains(stdout, "authentication failed") {
		t.Fatalf("verify with the wrong key: error = %v\n%s", err, stdout)
	}

	if _, _, err := run(t, "state", "rekey", "--state-file", path,
		"--state-passphrase-env", "PRISM_TEST_OLD_KEY", "--new-passphrase-env", "PRISM_TEST_NEW_KEY", "--yes"); err != nil {
		t.Fatalf("rekey error = %v", err)
	}
	stdout, _, err = run(t, "state", "inspect", "--state-file", path, "--state-passphrase-env", "PRISM_TEST_NEW_KEY", "--json")
	if err != nil {
		t.Fatalf("inspect with the new key: %v", err)
	}
	var sum stateSummary
	if err := json.Unmarshal([]byte(stdout), &sum); err != nil || !sum.Encrypted || len(sum.Keys) != 2 {
		t.Fatalf("summary after rekey = %+v, %v; want both keys of an encrypted journal", sum, err)
	}
	if _, _, err := run(t, "state", "verify", "--state-file", path, "--state-passphrase-env", "PRISM_TEST_OLD_KEY"); err == nil {
		t.Error("the old key still opens the journal after a rekey")
	}

	// A plaintext journal is encrypted in place.
	plain := filepath.Join(t.TempDir(), "plain.jsonl")
	writeJournal(t, plain, cp("a", 1))
	if _, _, err := run(t, "state", "rekey", "--state-file", plain, "--new-passphrase-env", "PRISM_TEST_NEW_KEY", "--yes"); err != nil {
		t.Fatalf("rekey of a plaintext journal: %v", err)
	}
	if format, _ := stream.DetectStateFileFormat(plain); format != stream.StateFileEncryptedJournal {
		t.Errorf("format after rekey = %q, want encrypted", format)
	}
}

// memJournalRedis is an in-memory stand-in for the Redis client.
type memJournalRedis struct {
	mu   sync.Mutex
	data map[string]string
}

func (m *memJournalRedis) Get(_ context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	value, ok := m.data[key]
	if !ok {
		return "", errors.New("redis: nil")
	}
	return value, nil
}

func (m *memJournalRedis) Set(_ context.Context, key string, value any, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = value.(string)
	return nil
}

func withMemRedis(t *testing.T) *memJournalRedis {
	t.Helper()
	mem := &memJournalRedis{data: map[string]string{}}
	original := openStateJournalRedis
	openStateJournalRedis = func(_, key string) (stream.JournalStore, func() error, error) {
		store, err := redisstate.NewRedisMetadataStore(mem, key)
		return store, func() error { return nil }, err
	}
	t.Cleanup(func() { openStateJournalRedis = original })
	return mem
}

// TestStateMigratesAFileJournalIntoRedis is the cross-backend recovery path:
// export a journal from one backend, import it into another.
func TestStateMigratesAFileJournalIntoRedis(t *testing.T) {
	withMemRedis(t)
	dir := t.TempDir()
	journal := filepath.Join(dir, "cursors.jsonl")
	writeJournal(t, journal, cp("a", 1), cp("b", 2))
	exportPath := filepath.Join(dir, "export.json")
	if _, _, err := run(t, "state", "export", "--state-file", journal, "-o", exportPath); err != nil {
		t.Fatal(err)
	}

	redisArgs := []string{"--state-redis-url", "redis://localhost:6379/0", "--state-redis-key", "prism:cursor:events"}
	if _, _, err := run(t, append([]string{"state", "import", exportPath, "--yes"}, redisArgs...)...); err != nil {
		t.Fatalf("import into redis: %v", err)
	}
	stdout, _, err := run(t, append([]string{"state", "inspect", "--json"}, redisArgs...)...)
	if err != nil {
		t.Fatal(err)
	}
	var sum stateSummary
	if err := json.Unmarshal([]byte(stdout), &sum); err != nil {
		t.Fatal(err)
	}
	if sum.Backend != "redis" || len(sum.Keys) != 2 || sum.Keys[1].Cursor != "b-cursor" {
		t.Fatalf("redis summary = %+v, want the two imported keys", sum)
	}
	if strings.Contains(stdout, "localhost:6379") {
		t.Error("the summary shows the Redis URL, which can carry credentials")
	}

	if _, _, err := run(t, append([]string{"state", "reset", "--all", "--yes"}, redisArgs...)...); err != nil {
		t.Fatalf("reset --all: %v", err)
	}
	stdout, _, err = run(t, append([]string{"state", "inspect"}, redisArgs...)...)
	if err != nil || !strings.Contains(stdout, "no checkpoints recorded") {
		t.Fatalf("inspect after reset: %v\n%s", err, stdout)
	}
}

// fakeLeaseAPI serves one coordination.k8s.io/v1 Lease.
type fakeLeaseAPI struct {
	mu    sync.Mutex
	lease map[string]any
	puts  int
}

func newFakeLeaseAPI(t *testing.T, holder string, epoch int, renewed time.Time) (*fakeLeaseAPI, *httptest.Server) {
	t.Helper()
	api := &fakeLeaseAPI{lease: map[string]any{
		"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
		"metadata": map[string]any{"name": "prism-leader", "namespace": "streaming", "resourceVersion": "7"},
		"spec": map[string]any{
			"holderIdentity": holder, "leaseDurationSeconds": 15, "leaseTransitions": epoch,
			"acquireTime": renewed.Add(-time.Minute).UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
			"renewTime":   renewed.UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
		},
	}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path != "/apis/coordination.k8s.io/v1/namespaces/streaming/leases/prism-leader" {
			http.NotFound(w, r)
			return
		}
		api.mu.Lock()
		defer api.mu.Unlock()
		switch r.Method {
		case http.MethodGet:
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			var next map[string]any
			if err := json.Unmarshal(body, &next); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			api.lease = next
			api.puts++
		default:
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		_ = json.NewEncoder(w).Encode(api.lease)
	}))
	t.Cleanup(srv.Close)
	return api, srv
}

func TestStateKubernetesLease(t *testing.T) {
	api, srv := newFakeLeaseAPI(t, "prism-0", 3, time.Now())
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	k8s := []string{"--k8s-lease", "prism-leader", "--k8s-namespace", "streaming",
		"--k8s-api-server", srv.URL, "--k8s-token-file", tokenFile}

	stdout, _, err := run(t, append([]string{"state", "inspect"}, k8s...)...)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	for _, want := range []string{"kubernetes lease streaming/prism-leader", "prism-0", "epoch", "3", "held"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("inspect output missing %q\n%s", want, stdout)
		}
	}
	if stdout, _, err := run(t, append([]string{"state", "verify"}, k8s...)...); err != nil || !strings.Contains(stdout, "ok:") {
		t.Fatalf("verify: %v\n%s", err, stdout)
	}

	exportPath := filepath.Join(t.TempDir(), "lease.json")
	if _, _, err := run(t, append([]string{"state", "export", "-o", exportPath}, k8s...)...); err != nil {
		t.Fatalf("export: %v", err)
	}
	if _, _, err := run(t, append([]string{"state", "import", exportPath, "--yes"}, k8s...)...); err == nil || !strings.Contains(err.Error(), "cannot be imported") {
		t.Fatalf("import of a lease: error = %v", err)
	}

	// Without --yes the lease is untouched.
	if _, _, err := run(t, append([]string{"state", "reset"}, k8s...)...); err == nil {
		t.Fatal("reset without --yes succeeded")
	}
	if api.puts != 0 {
		t.Fatalf("reset without --yes wrote the lease %d times", api.puts)
	}
	if _, _, err := run(t, append([]string{"state", "reset", "--yes"}, k8s...)...); err != nil {
		t.Fatalf("reset --yes: %v", err)
	}
	spec := api.lease["spec"].(map[string]any)
	if spec["holderIdentity"] != "" || spec["leaseTransitions"] != float64(3) {
		t.Errorf("lease after reset = %v, want it released with the epoch kept for fencing", spec)
	}
	stdout, _, err = run(t, append([]string{"state", "inspect"}, k8s...)...)
	if err != nil || !strings.Contains(stdout, "no instance holds the lease") {
		t.Fatalf("inspect after reset: %v\n%s", err, stdout)
	}
}
