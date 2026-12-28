package cli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	redisstate "github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// prism state inspects and repairs checkpoint state without reading backend
// files or Redis keys by hand. Three backends are supported:
//
//   - file: a --state-file, in any of its three formats (a JSON state
//     document, a plaintext cursor journal, an encrypted cursor journal);
//   - redis: a cursor journal kept under one Redis key;
//   - kubernetes: the coordination.k8s.io Lease that holds leadership.
//
// Read-only subcommands (inspect, verify, export) never change anything.
// The others (import, reset, rekey) print what they would do, require --yes
// to do it, honour --dry-run, and back a file up before rewriting it.

// stateExportFormat and stateExportVersion identify the portable document
// prism state export writes and prism state import reads.
const (
	stateExportFormat  = "prism-state-export"
	stateExportVersion = 1
)

// State kinds: what a backend holds.
const (
	stateKindState   = "state"
	stateKindJournal = "journal"
	stateKindLease   = "lease"
)

// stateExport is the portable form of a backend's state.
type stateExport struct {
	Format      string                  `json:"format"`
	Version     int                     `json:"version"`
	ExportedAt  time.Time               `json:"exported_at"`
	Backend     string                  `json:"backend"`
	Kind        string                  `json:"kind"`
	Location    string                  `json:"location"`
	Partitioned bool                    `json:"partitioned,omitempty"`
	Streams     map[string]stream.State `json:"streams,omitempty"`
	Journal     []stream.CursorMetadata `json:"journal,omitempty"`
	Lease       *stream.LeaseRecord     `json:"lease,omitempty"`
}

// stateCmdFlags are the options every prism state subcommand shares.
type stateCmdFlags struct {
	stateFile string
	network   string

	redisURL string
	redisKey string

	k8sLease     string
	k8sNamespace string
	k8sAPIServer string
	k8sTokenFile string
	k8sCAFile    string

	key       stateKeyFlags
	streamIDs []string
	keys      []string
	all       bool
	asJSON    bool
	yes       bool
	noBackup  bool
}

// stateKeyFlags describe how an encrypted journal's key is obtained. They
// mirror the streaming commands' --state-passphrase-* and --state-kms-*.
type stateKeyFlags struct {
	passphraseEnv  string
	passphraseFile string
	kmsProvider    string
	kmsKeyID       string
	kmsRegion      string
	kmsTokenEnv    string
}

// source resolves the key source, or nil when none was configured.
func (k stateKeyFlags) source() (stream.KeySource, error) {
	return stateKeySource(&streamFlags{
		statePassphraseEnv:  k.passphraseEnv,
		statePassphraseFile: k.passphraseFile,
		stateKMSProvider:    k.kmsProvider,
		stateKMSKeyID:       k.kmsKeyID,
		stateKMSRegion:      k.kmsRegion,
		stateKMSTokenEnv:    k.kmsTokenEnv,
	})
}

func (k *stateKeyFlags) register(cmd *cobra.Command, prefix, what string) {
	flags := cmd.Flags()
	flags.StringVar(&k.passphraseEnv, prefix+"passphrase-env", "",
		"environment variable holding the passphrase of the "+what)
	flags.StringVar(&k.passphraseFile, prefix+"passphrase-file", "",
		"file holding the passphrase of the "+what)
	flags.StringVar(&k.kmsProvider, prefix+"kms-provider", "",
		`key management service of the `+what+`: "aws" or "gcp"`)
	flags.StringVar(&k.kmsKeyID, prefix+"kms-key-id", "",
		"key of the "+what+" in the key management service (an ARN for AWS, a resource name for GCP)")
	flags.StringVar(&k.kmsRegion, prefix+"kms-region", "",
		"region of the AWS key of the "+what+" (default us-east-1, else $AWS_REGION)")
	flags.StringVar(&k.kmsTokenEnv, prefix+"kms-token-env", gcsTokenEnvVar,
		"environment variable holding the OAuth token for the GCP key of the "+what)
}

// configured reports whether any key flag was given.
func (k stateKeyFlags) configured() bool {
	return k.passphraseEnv != "" || k.passphraseFile != "" || k.kmsProvider != ""
}

// registerBackend adds the backend selection flags to a subcommand.
func (f *stateCmdFlags) registerBackend(cmd *cobra.Command) {
	flags := cmd.Flags()
	flags.StringVar(&f.stateFile, "state-file", "",
		"file backend: a state file, cursor journal or encrypted cursor journal")
	flags.StringVar(&f.redisURL, "state-redis-url", "",
		"Redis URL of the redis backend (default $PRISM_STATE_REDIS_URL; credentials can come from @/path/to/file or --state-redis-url-file)")
	flags.StringVar(&f.redisKey, "state-redis-key", "",
		"redis backend: the Redis key holding the cursor journal, e.g. prism:cursor:events")
	flags.StringVar(&f.k8sLease, "k8s-lease", "",
		"kubernetes backend: the name of the coordination.k8s.io Lease holding leadership")
	flags.StringVar(&f.k8sNamespace, "k8s-namespace", "",
		"namespace of --k8s-lease (default $POD_NAMESPACE, else the service account's namespace)")
	flags.StringVar(&f.k8sAPIServer, "k8s-api-server", "",
		"Kubernetes API server URL (default the in-cluster service)")
	flags.StringVar(&f.k8sTokenFile, "k8s-token-file", "",
		"bearer token file for the Kubernetes API (default the in-cluster service account token)")
	flags.StringVar(&f.k8sCAFile, "k8s-ca-file", "",
		"CA bundle of the Kubernetes API (default the in-cluster service account CA)")
	f.key.register(cmd, "state-", "encrypted state file")
	registerSecretFlags(cmd)
}

// stateBackend is one opened backend.
type stateBackend struct {
	name     string // "file", "redis" or "kubernetes"
	kind     string // stateKindState, stateKindJournal or stateKindLease
	location string // shown to the operator; never carries credentials
	path     string
	format   stream.StateFileFormat
	journal  stream.JournalStore
	enc      *stream.EncryptedStateStore
	lease    stream.LeaseBackend
	closeFn  func() error
}

func (b *stateBackend) close() error {
	if b == nil || b.closeFn == nil {
		return nil
	}
	return b.closeFn()
}

// openStateJournalRedis opens the Redis journal at key. Tests replace it
// with an in-memory client.
var openStateJournalRedis = func(redisURL, key string) (stream.JournalStore, func() error, error) {
	client, err := redisstate.NewRedisClient(redisURL)
	if err != nil {
		return nil, nil, err
	}
	store, err := redisstate.NewRedisMetadataStore(client, key)
	if err != nil {
		return nil, nil, errors.Join(err, client.Close())
	}
	return store, client.Close, nil
}

// openStateLease opens the Kubernetes Lease backend. Tests replace it.
var openStateLease = func(cfg stream.K8sLeaseConfig) (stream.LeaseBackend, error) {
	return stream.NewK8sLeaseBackend(cfg)
}

// openBackend opens the one backend the flags select. A missing file is an
// error unless allowMissing; the caller then decides what to create.
func (f *stateCmdFlags) openBackend(allowMissing bool) (*stateBackend, error) {
	selected := 0
	for _, set := range []bool{f.stateFile != "", f.redisKey != "", f.k8sLease != ""} {
		if set {
			selected++
		}
	}
	switch {
	case selected == 0:
		return nil, errors.New("select a backend: --state-file, --state-redis-key or --k8s-lease")
	case selected > 1:
		return nil, errors.New("select exactly one backend: --state-file, --state-redis-key or --k8s-lease")
	}

	switch {
	case f.redisKey != "":
		url := f.redisURL
		if url == "" {
			url = os.Getenv("PRISM_STATE_REDIS_URL")
		}
		if url == "" {
			return nil, errors.New("--state-redis-key needs --state-redis-url or $PRISM_STATE_REDIS_URL")
		}
		journal, closer, err := openStateJournalRedis(url, f.redisKey)
		if err != nil {
			return nil, err
		}
		return &stateBackend{
			name: "redis", kind: stateKindJournal, location: "redis key " + f.redisKey,
			journal: journal, closeFn: closer,
		}, nil

	case f.k8sLease != "":
		lease, err := openStateLease(stream.K8sLeaseConfig{
			Name:      f.k8sLease,
			Namespace: f.k8sNamespace,
			APIServer: f.k8sAPIServer,
			TokenFile: f.k8sTokenFile,
			CAFile:    f.k8sCAFile,
		})
		if err != nil {
			return nil, err
		}
		where := "kubernetes lease " + f.k8sLease
		if f.k8sNamespace != "" {
			where = "kubernetes lease " + f.k8sNamespace + "/" + f.k8sLease
		}
		return &stateBackend{name: "kubernetes", kind: stateKindLease, location: where, lease: lease}, nil
	}

	format, err := stream.DetectStateFileFormat(f.stateFile)
	if err != nil {
		return nil, err
	}
	b := &stateBackend{name: "file", path: f.stateFile, format: format, location: "state file " + f.stateFile}
	switch format {
	case stream.StateFileMissing:
		if !allowMissing {
			return nil, fmt.Errorf("state file %s does not exist or is empty", f.stateFile)
		}
	case stream.StateFileDocument:
		b.kind = stateKindState
	case stream.StateFileJournal:
		b.kind = stateKindJournal
		store, err := stream.NewSharedFileMetadataStore(f.stateFile)
		if err != nil {
			return nil, err
		}
		b.journal = store
	case stream.StateFileEncryptedJournal:
		b.kind = stateKindJournal
		source, err := f.key.source()
		if err != nil {
			return nil, err
		}
		if source == nil {
			return nil, fmt.Errorf("%s is encrypted: pass --state-passphrase-env, --state-passphrase-file or --state-kms-provider (or set $PRISM_STATE_KEY)", f.stateFile)
		}
		enc, err := openStateEncryptedStore(f.stateFile, source, f.network)
		if err != nil {
			return nil, err
		}
		b.journal, b.enc = enc, enc
	}
	return b, nil
}

// snapshot reads everything the backend holds.
func (b *stateBackend) snapshot(ctx context.Context) (stateExport, error) {
	exp := stateExport{
		Format: stateExportFormat, Version: stateExportVersion,
		ExportedAt: time.Now().UTC(), Backend: b.name, Kind: b.kind, Location: b.location,
	}
	switch b.kind {
	case stateKindState:
		doc, err := stream.ReadStateDocument(b.path)
		if err != nil {
			return stateExport{}, err
		}
		exp.Partitioned, exp.Streams = doc.Partitioned, doc.Streams
	case stateKindJournal:
		entries, err := b.journal.All(ctx)
		if err != nil {
			return stateExport{}, err
		}
		exp.Journal = entries
	case stateKindLease:
		rec, found, err := b.lease.Read(ctx)
		if err != nil {
			return stateExport{}, err
		}
		if found {
			exp.Lease = &rec
		}
	}
	return exp, nil
}

func newStateCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "state",
		Short: "Inspect, verify, export, import, reset or rekey checkpoint state",
		Long: `Inspect and repair checkpoint state without reading backend files or
Redis keys by hand.

Pick one backend:

  --state-file PATH       a state file (JSON), cursor journal (.jsonl), or
                          encrypted cursor journal (with --state-passphrase-*
                          or --state-kms-*)
  --state-redis-key KEY   a cursor journal in Redis (with --state-redis-url)
  --k8s-lease NAME        the Kubernetes Lease that holds leadership

inspect, verify and export only read. import, reset and rekey change state:
they print what they would do and need --yes to do it (--dry-run previews
without --yes). A file is backed up to <file>.backup-<time> before it is
rewritten. Stop the streams that write the state before changing it.

The runbook is docs/operations/state_recovery.md.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	cmd.AddCommand(
		newStateInspectCmd(g, stdout),
		newStateVerifyCmd(g, stdout),
		newStateExportCmd(g, stdout, stderr),
		newStateImportCmd(g, stdout),
		newStateResetCmd(g, stdout),
		newStateRekeyCmd(g, stdout),
	)
	return cmd
}

// withBackend opens the backend, runs fn and closes it.
func withBackend(f *stateCmdFlags, allowMissing bool, fn func(*stateBackend) error) (err error) {
	b, err := f.openBackend(allowMissing)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.close()) }()
	return fn(b)
}

func newStateInspectCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	cmd := &cobra.Command{
		Use:   "inspect",
		Short: "Show what a state backend holds",
		Example: `  prism state inspect --state-file ./prism.state.json
  prism state inspect --state-redis-key prism:cursor:events --json
  prism state inspect --k8s-lease prism-leader --k8s-namespace streaming`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withBackend(f, false, func(b *stateBackend) error {
				exp, err := b.snapshot(cmd.Context())
				if err != nil {
					return err
				}
				if f.asJSON {
					return writeJSON(stdout, summarizeState(exp, b))
				}
				return printStateSummary(stdout, summarizeState(exp, b))
			})
		},
	}
	f.registerBackend(cmd)
	cmd.Flags().BoolVar(&f.asJSON, "json", false, "print the summary as JSON")
	return cmd
}

// stateSummary is what inspect reports.
type stateSummary struct {
	Backend     string           `json:"backend"`
	Kind        string           `json:"kind"`
	Location    string           `json:"location"`
	Encrypted   bool             `json:"encrypted,omitempty"`
	Partitioned bool             `json:"partitioned,omitempty"`
	Streams     []streamSummary  `json:"streams,omitempty"`
	Keys        []journalSummary `json:"keys,omitempty"`
	Lease       *leaseSummary    `json:"lease,omitempty"`
}

type streamSummary struct {
	ID             string    `json:"id"`
	Source         string    `json:"source"`
	Ledger         uint32    `json:"ledger"`
	Cursor         string    `json:"cursor"`
	LastID         string    `json:"last_id,omitempty"`
	UpdatedAt      time.Time `json:"updated_at"`
	CheckpointMode string    `json:"checkpoint_mode,omitempty"`
	History        int       `json:"history"`
	DedupWindow    int       `json:"dedup_window"`
}

type journalSummary struct {
	Key        string    `json:"key"`
	Entries    int       `json:"entries"`
	Cursor     string    `json:"cursor"`
	Ledger     uint32    `json:"ledger"`
	RecordedAt time.Time `json:"recorded_at"`
}

type leaseSummary struct {
	Present    bool      `json:"present"`
	Holder     string    `json:"holder,omitempty"`
	Epoch      uint64    `json:"epoch,omitempty"`
	AcquiredAt time.Time `json:"acquired_at,omitzero"`
	RenewedAt  time.Time `json:"renewed_at,omitzero"`
	ExpiresAt  time.Time `json:"expires_at,omitzero"`
	Status     string    `json:"status"`
}

func summarizeState(exp stateExport, b *stateBackend) stateSummary {
	sum := stateSummary{
		Backend: exp.Backend, Kind: exp.Kind, Location: exp.Location,
		Encrypted: b.enc != nil, Partitioned: exp.Partitioned,
	}
	ids := make([]string, 0, len(exp.Streams))
	for id := range exp.Streams {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		st := exp.Streams[id]
		sum.Streams = append(sum.Streams, streamSummary{
			ID: id, Source: st.Source, Ledger: st.Ledger, Cursor: st.PagingToken, LastID: st.LastID,
			UpdatedAt: st.UpdatedAt, CheckpointMode: st.CheckpointMode,
			History: len(st.History), DedupWindow: len(st.DedupWindow),
		})
	}
	byKey := map[string]*journalSummary{}
	var order []string
	for _, e := range exp.Journal {
		js, ok := byKey[e.Key]
		if !ok {
			js = &journalSummary{Key: e.Key}
			byKey[e.Key] = js
			order = append(order, e.Key)
		}
		js.Entries++
		js.Cursor, js.Ledger, js.RecordedAt = e.Cursor, e.Ledger, e.RecordedAt
	}
	sort.Strings(order)
	for _, key := range order {
		sum.Keys = append(sum.Keys, *byKey[key])
	}
	if exp.Kind == stateKindLease {
		ls := &leaseSummary{Status: "released"}
		if exp.Lease != nil {
			l := exp.Lease
			ls.Present, ls.Holder, ls.Epoch = true, l.Holder, l.Epoch
			ls.AcquiredAt, ls.RenewedAt, ls.ExpiresAt = l.AcquiredAt, l.RenewedAt, l.ExpiresAt
			ls.Status = "held"
			if l.Expired(time.Now()) {
				ls.Status = "expired"
			}
		}
		sum.Lease = ls
	}
	return sum
}

func printStateSummary(w io.Writer, sum stateSummary) error {
	what := sum.Kind
	if sum.Encrypted {
		what = "encrypted " + what
	}
	if sum.Partitioned {
		what = "shared " + what
	}
	fmt.Fprintf(w, "%s (%s, %s backend)\n", sum.Location, what, sum.Backend)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	switch sum.Kind {
	case stateKindState:
		if len(sum.Streams) == 0 {
			fmt.Fprintln(w, "no streams recorded")
			return nil
		}
		fmt.Fprintln(tw, "STREAM\tSOURCE\tLEDGER\tCURSOR\tUPDATED\tMODE\tHISTORY\tDEDUP")
		for _, s := range sum.Streams {
			fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%s\t%d\t%d\n",
				s.ID, s.Source, s.Ledger, s.Cursor, formatStateTime(s.UpdatedAt), s.CheckpointMode, s.History, s.DedupWindow)
		}
	case stateKindJournal:
		if len(sum.Keys) == 0 {
			fmt.Fprintln(w, "no checkpoints recorded")
			return nil
		}
		fmt.Fprintln(tw, "KEY\tENTRIES\tLEDGER\tCURSOR\tRECORDED")
		for _, k := range sum.Keys {
			fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t%s\n", k.Key, k.Entries, k.Ledger, k.Cursor, formatStateTime(k.RecordedAt))
		}
	case stateKindLease:
		l := sum.Lease
		if !l.Present {
			fmt.Fprintln(w, "no instance holds the lease")
			return nil
		}
		fmt.Fprintf(tw, "holder\t%s\n", l.Holder)
		fmt.Fprintf(tw, "epoch\t%d\n", l.Epoch)
		fmt.Fprintf(tw, "acquired\t%s\n", formatStateTime(l.AcquiredAt))
		fmt.Fprintf(tw, "renewed\t%s\n", formatStateTime(l.RenewedAt))
		fmt.Fprintf(tw, "expires\t%s\n", formatStateTime(l.ExpiresAt))
		fmt.Fprintf(tw, "status\t%s\n", l.Status)
	}
	return tw.Flush()
}

func formatStateTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// stateProblem is one finding of prism state verify.
type stateProblem struct {
	Severity string `json:"severity"` // "error" or "warning"
	Where    string `json:"where"`
	Message  string `json:"message"`
}

func newStateVerifyCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "Check a state backend for corruption and inconsistencies",
		Long: `Check that a state backend can be read and that what it holds is consistent.
Errors (an unreadable or unauthenticated entry, a stream without a source,
a cursor that went backwards) make the command exit 1; warnings (an expired
lease, a journal line cut short by a crash) are reported but do not.`,
		Example: `  prism state verify --state-file ./prism.state.json
  prism state verify --state-file ./cursors.jsonl --state-passphrase-env PRISM_STATE_PASSPHRASE`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withBackend(f, false, func(b *stateBackend) error {
				problems, checked, err := verifyState(cmd.Context(), b)
				if err != nil {
					return err
				}
				if problems == nil {
					problems = []stateProblem{}
				}
				errorsFound := 0
				for _, p := range problems {
					if p.Severity == "error" {
						errorsFound++
					}
				}
				if f.asJSON {
					if err := writeJSON(stdout, struct {
						Location string         `json:"location"`
						Checked  int            `json:"checked"`
						OK       bool           `json:"ok"`
						Problems []stateProblem `json:"problems"`
					}{b.location, checked, errorsFound == 0, problems}); err != nil {
						return err
					}
				} else {
					for _, p := range problems {
						fmt.Fprintf(stdout, "%s: %s: %s\n", p.Severity, p.Where, p.Message)
					}
					if errorsFound == 0 {
						fmt.Fprintf(stdout, "ok: %s: %d %s verified\n", b.location, checked, verifiedNoun(b.kind, checked))
					}
				}
				if errorsFound > 0 {
					return fmt.Errorf("%s: verification found %d error(s)", b.location, errorsFound)
				}
				return nil
			})
		},
	}
	f.registerBackend(cmd)
	cmd.Flags().BoolVar(&f.asJSON, "json", false, "print the findings as JSON")
	return cmd
}

func verifiedNoun(kind string, n int) string {
	noun := map[string]string{stateKindState: "stream", stateKindJournal: "checkpoint", stateKindLease: "lease"}[kind]
	if n != 1 {
		noun += "s"
	}
	return noun
}

// verifyState checks what a backend holds. An error means the backend could
// not be read at all; findings about its content come back as problems.
func verifyState(ctx context.Context, b *stateBackend) (problems []stateProblem, checked int, err error) {
	add := func(severity, where, format string, args ...any) {
		problems = append(problems, stateProblem{Severity: severity, Where: where, Message: fmt.Sprintf(format, args...)})
	}
	now := time.Now()
	switch b.kind {
	case stateKindState:
		doc, err := stream.ReadStateDocument(b.path)
		if err != nil {
			add("error", b.location, "%v", err)
			return problems, 0, nil
		}
		for _, id := range doc.StreamIDs() {
			st := doc.Streams[id]
			where := "stream " + id
			checked++
			if doc.Partitioned {
				if err := stream.ValidateStreamID(id); err != nil {
					add("error", where, "%v", err)
				}
			}
			if st.Source == "" {
				add("error", where, "no source: the state does not say which stream wrote it")
			}
			if st.PagingToken == "" && st.Ledger != 0 {
				add("error", where, "ledger %d is recorded without a cursor to resume from", st.Ledger)
			}
			switch st.CheckpointMode {
			case "", stream.CheckpointModeRecord, stream.CheckpointModePage, stream.CheckpointModeLedger:
			default:
				add("error", where, "unknown checkpoint mode %q", st.CheckpointMode)
			}
			if st.UpdatedAt.After(now.Add(5 * time.Minute)) {
				add("warning", where, "updated_at %s is in the future: check the clock of the host that wrote it", formatStateTime(st.UpdatedAt))
			}
			for i := 1; i < len(st.History); i++ {
				prev, cur := st.History[i-1], st.History[i]
				if cur.RecordedAt.Before(prev.RecordedAt) {
					add("error", where, "history checkpoint %d was recorded before the one preceding it", i)
				}
				if cur.Ledger < prev.Ledger {
					add("warning", where, "history moves back from ledger %d to %d (a rewind, or a restore from an older position)", prev.Ledger, cur.Ledger)
				}
			}
			seen := make(map[string]struct{}, len(st.DedupWindow))
			for _, key := range st.DedupWindow {
				if key == "" {
					add("error", where, "the dedup window holds an empty fingerprint")
					continue
				}
				if _, dup := seen[key]; dup {
					add("error", where, "the dedup window holds %q twice", key)
				}
				seen[key] = struct{}{}
			}
		}

	case stateKindJournal:
		var entries []stream.CursorMetadata
		if plain, ok := b.journal.(*stream.FileMetadataStore); ok {
			scan, err := plain.Scan(ctx)
			if err != nil {
				return nil, 0, err
			}
			for _, line := range scan.Malformed {
				add("warning", fmt.Sprintf("line %d", line), "not a cursor checkpoint (usually a line a crash cut short); the pruner drops it")
			}
			entries = scan.Entries
		} else {
			all, err := b.journal.All(ctx)
			if err != nil {
				if errors.Is(err, stream.ErrStateAuthentication) {
					add("error", b.location, "%v", err)
					return problems, 0, nil
				}
				return nil, 0, err
			}
			entries = all
		}
		last := map[string]stream.CursorMetadata{}
		for i, e := range entries {
			checked++
			where := fmt.Sprintf("checkpoint %d (key %q)", i+1, e.Key)
			if e.Key == "" {
				add("error", where, "no stream key")
			}
			if e.Cursor == "" {
				add("error", where, "no cursor to resume from")
			}
			if e.RecordedAt.IsZero() {
				add("warning", where, "no recorded_at: age-based pruning cannot judge it")
			}
			if prev, ok := last[e.Key]; ok {
				if e.RecordedAt.Before(prev.RecordedAt) {
					add("warning", where, "recorded before the previous checkpoint of the same key")
				}
				if e.Ledger != 0 && prev.Ledger != 0 && e.Ledger < prev.Ledger {
					add("warning", where, "the cursor moves back from ledger %d to %d (a rewind, or a restore from an older position)", prev.Ledger, e.Ledger)
				}
			}
			last[e.Key] = e
		}

	case stateKindLease:
		rec, found, err := b.lease.Read(ctx)
		if err != nil {
			return nil, 0, err
		}
		if !found {
			add("warning", b.location, "no instance holds the lease; the next instance to start will take it")
			return problems, 0, nil
		}
		checked = 1
		if rec.Epoch == 0 {
			add("error", b.location, "epoch 0: the lease has no fencing token")
		}
		if !rec.ExpiresAt.IsZero() && rec.ExpiresAt.Before(rec.RenewedAt) {
			add("error", b.location, "expires (%s) before it was last renewed (%s)", formatStateTime(rec.ExpiresAt), formatStateTime(rec.RenewedAt))
		}
		if rec.Expired(now) {
			add("warning", b.location, "held by %s but expired at %s: the holder has stopped renewing it", rec.Holder, formatStateTime(rec.ExpiresAt))
		}
	}
	return problems, checked, nil
}

func newStateExportCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	var output string
	cmd := &cobra.Command{
		Use:   "export",
		Short: "Write a backend's state as a portable JSON document",
		Long: `Write everything a backend holds as one JSON document that prism state import
reads back, into the same backend or another of the same kind (a file
journal into Redis, for instance).

An encrypted journal is exported decrypted: protect the export as you would
protect the key.`,
		Example: `  prism state export --state-file ./prism.state.json -o state-backup.json
  prism state export --state-redis-key prism:cursor:events > cursors.json`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withBackend(f, false, func(b *stateBackend) error {
				exp, err := b.snapshot(cmd.Context())
				if err != nil {
					return err
				}
				if b.enc != nil {
					fmt.Fprintln(stderr, "prism: the export is decrypted; protect it as you protect the key")
				}
				if output == "" || output == "-" {
					return writeJSON(stdout, exp)
				}
				data, err := json.MarshalIndent(exp, "", "  ")
				if err != nil {
					return err
				}
				if err := os.WriteFile(output, append(data, '\n'), 0o600); err != nil {
					return fmt.Errorf("writing the export: %w", err)
				}
				fmt.Fprintf(stderr, "prism: exported %s to %s\n", b.location, output)
				return nil
			})
		},
	}
	f.registerBackend(cmd)
	cmd.Flags().StringVarP(&output, "output", "o", "", "write the export to this file (mode 0600) instead of stdout")
	return cmd
}

// confirmChange is the gate in front of every change: the plan is always
// printed, --dry-run stops there, and without --yes the change is refused.
func confirmChange(w io.Writer, g *globalFlags, yes bool, plan []string) (apply bool, err error) {
	for _, line := range plan {
		fmt.Fprintf(w, "plan: %s\n", line)
	}
	if g != nil && g.dryRun {
		fmt.Fprintln(w, "dry run: nothing was changed")
		return false, nil
	}
	if !yes {
		return false, errors.New("refusing to change state without --yes (use --dry-run to preview)")
	}
	return true, nil
}

// backupFile copies path to <path>.backup-<time> and returns the copy's
// name. A missing file needs no backup.
func backupFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading %s for a backup: %w", path, err)
	}
	backup := fmt.Sprintf("%s.backup-%d", path, time.Now().UTC().UnixNano())
	if err := os.WriteFile(backup, data, 0o600); err != nil {
		return "", fmt.Errorf("writing the backup %s: %w", backup, err)
	}
	return backup, nil
}

func (f *stateCmdFlags) backup(w io.Writer, b *stateBackend) error {
	if b.path == "" || f.noBackup {
		return nil
	}
	backup, err := backupFile(b.path)
	if err != nil {
		return err
	}
	if backup != "" {
		fmt.Fprintf(w, "backup: %s\n", backup)
	}
	return nil
}

func newStateImportCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	cmd := &cobra.Command{
		Use:   "import FILE",
		Short: "Replace a backend's state with a prism state export",
		Long: `Replace what a backend holds with a document written by prism state export
("-" reads it from stdin). The export must be of the same kind as the
backend: a state file export into a state file, a journal (file or Redis)
into a journal. A Kubernetes lease cannot be imported: it is re-acquired by
the next leader.

A --state-file that does not exist yet is created in the export's format;
with --state-passphrase-* or --state-kms-* a journal is created encrypted.`,
		Example: `  prism state import state-backup.json --state-file ./prism.state.json --dry-run
  prism state import cursors.json --state-redis-key prism:cursor:events --yes`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			exp, err := readStateExport(cmd.InOrStdin(), args[0])
			if err != nil {
				return err
			}
			return withBackend(f, true, func(b *stateBackend) error {
				return importState(cmd.Context(), stdout, g, f, b, exp)
			})
		},
	}
	f.registerBackend(cmd)
	registerChangeFlags(cmd, f)
	return cmd
}

func registerChangeFlags(cmd *cobra.Command, f *stateCmdFlags) {
	cmd.Flags().BoolVar(&f.yes, "yes", false, "make the change (without it the plan is printed and nothing changes)")
	cmd.Flags().BoolVar(&f.noBackup, "no-backup", false, "do not keep a <file>.backup-<time> copy of a file before rewriting it")
}

func readStateExport(stdin io.Reader, name string) (stateExport, error) {
	r := stdin
	if name != "-" {
		file, err := os.Open(name)
		if err != nil {
			return stateExport{}, fmt.Errorf("opening the export: %w", err)
		}
		defer func() { _ = file.Close() }()
		r = file
	}
	var exp stateExport
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&exp); err != nil {
		return stateExport{}, fmt.Errorf("%s is not a prism state export: %w", name, err)
	}
	if exp.Format != stateExportFormat {
		return stateExport{}, fmt.Errorf("%s is not a prism state export (format %q)", name, exp.Format)
	}
	if exp.Version != stateExportVersion {
		return stateExport{}, fmt.Errorf("%s is export version %d, but this build reads version %d", name, exp.Version, stateExportVersion)
	}
	switch exp.Kind {
	case stateKindState, stateKindJournal, stateKindLease:
	default:
		return stateExport{}, fmt.Errorf("%s holds unknown state kind %q", name, exp.Kind)
	}
	return exp, nil
}

func importState(ctx context.Context, w io.Writer, g *globalFlags, f *stateCmdFlags, b *stateBackend, exp stateExport) error {
	if exp.Kind == stateKindLease || b.kind == stateKindLease {
		return errors.New("a lease cannot be imported: the next leader acquires it; use prism state reset to release a stuck one")
	}
	target := b.kind
	if b.format == stream.StateFileMissing {
		target = exp.Kind // a new file takes the export's format
	}
	if target != exp.Kind {
		return fmt.Errorf("cannot import a %s export into %s, which holds a %s", exp.Kind, b.location, target)
	}

	before, err := describeCurrent(ctx, b)
	if err != nil {
		return err
	}
	var plan []string
	switch exp.Kind {
	case stateKindState:
		plan = append(plan, fmt.Sprintf("replace %s in %s with %d stream(s) from the export: %s",
			before, b.location, len(exp.Streams), strings.Join(sortedKeys(exp.Streams), ", ")))
	case stateKindJournal:
		plan = append(plan, fmt.Sprintf("replace %s in %s with %d checkpoint(s) from the export", before, b.location, len(exp.Journal)))
	}
	apply, err := confirmChange(w, g, f.yes, plan)
	if err != nil || !apply {
		return err
	}
	if err := f.backup(w, b); err != nil {
		return err
	}

	switch exp.Kind {
	case stateKindState:
		streams := exp.Streams
		partitioned := exp.Partitioned || len(streams) > 1
		err = stream.UpdateStateDocument(b.path, func(doc *stream.StateDocument) error {
			doc.Partitioned = partitioned
			doc.Streams = streams
			return nil
		})
	case stateKindJournal:
		journal := b.journal
		if journal == nil { // a new file
			journal, err = f.newJournal(b.path)
			if err != nil {
				return err
			}
		}
		err = journal.Replace(ctx, exp.Journal)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "imported into %s\n", b.location)
	return nil
}

// newJournal creates the journal a new --state-file import writes:
// encrypted when key flags were given, plaintext otherwise.
// openStateEncryptedStore opens an encrypted journal for a state command.
//
// Streaming commands bind entries to the network identity. Files written by
// older library callers (or tests) may still carry the empty identity; when
// the first entry is bound to that empty identity, the state command opens
// it with the same identity so inspect/verify/rekey keep working.
func openStateEncryptedStore(path string, source stream.KeySource, network string) (*stream.EncryptedStateStore, error) {
	pass := stateNetworkPassphrase(network)
	if pass != "" {
		if data, err := os.ReadFile(path); err == nil {
			scanner := bufio.NewScanner(bytes.NewReader(data))
			for scanner.Scan() {
				line := bytes.TrimSpace(scanner.Bytes())
				if len(line) == 0 {
					continue
				}
				var env struct {
					Alg         string `json:"alg"`
					NetworkHash string `json:"network_hash"`
				}
				if json.Unmarshal(line, &env) == nil && env.Alg == "" {
					if env.NetworkHash == fmt.Sprintf("%x", sha256.Sum256(nil)) {
						pass = ""
					}
					break
				}
			}
		}
	}
	return stream.NewEncryptedStateStoreWithOptions(path, source, stream.EncryptedStateOptions{
		NetworkPassphrase: pass,
	})
}

func (f *stateCmdFlags) newJournal(path string) (stream.JournalStore, error) {
	if f.key.configured() {
		source, err := f.key.source()
		if err != nil {
			return nil, err
		}
		return stream.NewEncryptedStateStoreWithOptions(path, source, stream.EncryptedStateOptions{
			NetworkPassphrase: stateNetworkPassphrase(f.network),
		})
	}
	return stream.NewSharedFileMetadataStore(path)
}

// describeCurrent summarises what a backend holds now, for a plan.
func describeCurrent(ctx context.Context, b *stateBackend) (string, error) {
	switch {
	case b.format == stream.StateFileMissing && b.name == "file":
		return "nothing (the file does not exist yet)", nil
	case b.kind == stateKindState:
		doc, err := stream.ReadStateDocument(b.path)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d stream(s)", len(doc.Streams)), nil
	case b.kind == stateKindJournal:
		entries, err := b.journal.All(ctx)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%d checkpoint(s)", len(entries)), nil
	}
	return "the lease", nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func newStateResetCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Forget saved positions, or release a stuck lease",
		Long: `Remove saved positions so the affected streams start again from their
configured position (--from, or the network head):

  state file   --stream-id ID (repeatable) removes those streams; --all removes
               the file
  journal      --key KEY (repeatable) removes that key's checkpoints; --all
               empties the journal
  lease        releases the Kubernetes Lease so a standby can take over at
               once; the epoch is kept, so the old holder stays fenced`,
		Example: `  prism state reset --state-file ./prism.state.json --stream-id events/3f9c2a7b1d4e6f08 --dry-run
  prism state reset --state-redis-key prism:cursor:events --all --yes
  prism state reset --k8s-lease prism-leader --yes`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return withBackend(f, false, func(b *stateBackend) error {
				return resetState(cmd.Context(), stdout, g, f, b)
			})
		},
	}
	f.registerBackend(cmd)
	cmd.Flags().StringArrayVar(&f.streamIDs, "stream-id", nil, "stream of a state file to reset (repeatable)")
	cmd.Flags().StringArrayVar(&f.keys, "key", nil, "journal key whose checkpoints to remove (repeatable)")
	cmd.Flags().BoolVar(&f.all, "all", false, "reset every stream or key of the backend")
	registerChangeFlags(cmd, f)
	return cmd
}

func resetState(ctx context.Context, w io.Writer, g *globalFlags, f *stateCmdFlags, b *stateBackend) error {
	switch b.kind {
	case stateKindState:
		if len(f.keys) > 0 {
			return errors.New("--key selects journal checkpoints; a state file is reset with --stream-id or --all")
		}
		if (len(f.streamIDs) > 0) == f.all {
			return errors.New("pass --stream-id (repeatable) or --all")
		}
		doc, err := stream.ReadStateDocument(b.path)
		if err != nil {
			return err
		}
		remove := f.streamIDs
		if f.all {
			remove = doc.StreamIDs()
		}
		for _, id := range remove {
			if _, ok := doc.Streams[id]; !ok {
				return fmt.Errorf("%s has no stream %q (it holds: %s)", b.location, id, strings.Join(doc.StreamIDs(), ", "))
			}
		}
		plan := []string{fmt.Sprintf("remove %d of %d stream(s) from %s: %s", len(remove), len(doc.Streams), b.location, strings.Join(remove, ", "))}
		if len(remove) == len(doc.Streams) {
			plan = append(plan, "the file is removed, as no stream is left")
		}
		apply, err := confirmChange(w, g, f.yes, plan)
		if err != nil || !apply {
			return err
		}
		if err := f.backup(w, b); err != nil {
			return err
		}
		if err := stream.UpdateStateDocument(b.path, func(doc *stream.StateDocument) error {
			for _, id := range remove {
				delete(doc.Streams, id)
			}
			return nil
		}); err != nil {
			return err
		}

	case stateKindJournal:
		if len(f.streamIDs) > 0 {
			return errors.New("--stream-id selects state file streams; a journal is reset with --key or --all")
		}
		if (len(f.keys) > 0) == f.all {
			return errors.New("pass --key (repeatable) or --all")
		}
		entries, err := b.journal.All(ctx)
		if err != nil {
			return err
		}
		drop := map[string]bool{}
		for _, key := range f.keys {
			drop[key] = true
		}
		kept := make([]stream.CursorMetadata, 0, len(entries))
		for _, e := range entries {
			if f.all || drop[e.Key] {
				continue
			}
			kept = append(kept, e)
		}
		for key := range drop {
			found := false
			for _, e := range entries {
				if e.Key == key {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("%s has no checkpoints for key %q", b.location, key)
			}
		}
		apply, err := confirmChange(w, g, f.yes, []string{
			fmt.Sprintf("remove %d of %d checkpoint(s) from %s", len(entries)-len(kept), len(entries), b.location),
		})
		if err != nil || !apply {
			return err
		}
		if err := f.backup(w, b); err != nil {
			return err
		}
		if err := b.journal.Replace(ctx, kept); err != nil {
			return err
		}

	case stateKindLease:
		if len(f.streamIDs) > 0 || len(f.keys) > 0 || f.all {
			return errors.New("a lease reset takes no --stream-id, --key or --all")
		}
		rec, found, err := b.lease.Read(ctx)
		if err != nil {
			return err
		}
		if !found {
			fmt.Fprintf(w, "%s is not held; nothing to release\n", b.location)
			return nil
		}
		apply, err := confirmChange(w, g, f.yes, []string{
			fmt.Sprintf("release %s held by %s at epoch %d; the next leader takes epoch %d", b.location, rec.Holder, rec.Epoch, rec.Epoch+1),
		})
		if err != nil || !apply {
			return err
		}
		if err := b.lease.Release(ctx, rec.Holder, rec.Epoch); err != nil {
			return err
		}
	}
	fmt.Fprintf(w, "reset %s\n", b.location)
	return nil
}

func newStateRekeyCmd(g *globalFlags, stdout io.Writer) *cobra.Command {
	f := &stateCmdFlags{network: g.network}
	next := &stateKeyFlags{}
	cmd := &cobra.Command{
		Use:   "rekey",
		Short: "Re-encrypt a cursor journal under a new key",
		Long: `Decrypt every checkpoint of an encrypted cursor journal with the current key
(--state-passphrase-*, --state-kms-*) and seal it again under a new one
(--new-passphrase-*, --new-kms-*), replacing the file atomically. A plaintext
journal is encrypted under the new key. The backup keeps the old encryption,
so it needs the old key to be read.`,
		Example: `  prism state rekey --state-file ./cursors.jsonl \
    --state-passphrase-env OLD_PASSPHRASE --new-passphrase-env NEW_PASSPHRASE --yes`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.stateFile == "" {
				return errors.New("rekey works on encrypted journals: pass --state-file")
			}
			if !next.configured() {
				return errors.New("pass the new key: --new-passphrase-env, --new-passphrase-file or --new-kms-provider")
			}
			return withBackend(f, false, func(b *stateBackend) error {
				return rekeyState(cmd.Context(), stdout, g, f, next, b)
			})
		},
	}
	f.registerBackend(cmd)
	next.register(cmd, "new-", "new key")
	registerChangeFlags(cmd, f)
	return cmd
}

func rekeyState(ctx context.Context, w io.Writer, g *globalFlags, f *stateCmdFlags, next *stateKeyFlags, b *stateBackend) error {
	if b.kind != stateKindJournal {
		return fmt.Errorf("%s is a JSON state file, which is not encrypted; only cursor journals are", b.location)
	}
	source, err := next.source()
	if err != nil {
		return err
	}
	entries, err := b.journal.All(ctx)
	if err != nil {
		return err
	}
	what := "re-encrypt"
	if b.enc == nil {
		what = "encrypt"
	}
	apply, err := confirmChange(w, g, f.yes, []string{
		fmt.Sprintf("%s %d checkpoint(s) of %s under the new key", what, len(entries), b.location),
	})
	if err != nil || !apply {
		return err
	}
	if err := f.backup(w, b); err != nil {
		return err
	}
	var n int
	if b.enc != nil {
		n, err = b.enc.Rekey(ctx, source)
	} else {
		n, err = stream.EncryptJournal(ctx, b.path, source)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "%sed %d checkpoint(s) of %s\n", what, n, b.location)
	return nil
}
