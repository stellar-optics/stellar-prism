package stream

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/scrypt"
)

// KDF constants and defaults for passphrase-derived state encryption keys.
const (
	KDFPBKDF2SHA256 = "pbkdf2-hmac-sha256"
	KDFArgon2id     = "argon2id"
	KDFScrypt       = "scrypt"

	// DefaultPBKDF2Iterations is the default work factor used to turn a
	// passphrase into an AES-256 key with PBKDF2-HMAC-SHA256.
	DefaultPBKDF2Iterations = 600000

	// DefaultArgon2Time, DefaultArgon2MemoryKiB, and DefaultArgon2Threads
	// are the default Argon2id parameters (64 MiB, 3 passes, 4 lanes).
	DefaultArgon2Time      uint32 = 3
	DefaultArgon2MemoryKiB uint32 = 64 * 1024
	DefaultArgon2Threads   uint8  = 4

	// DefaultScryptN, DefaultScryptR, and DefaultScryptP are the default
	// scrypt parameters (N=32768, r=8, p=1).
	DefaultScryptN = 32768
	DefaultScryptR = 8
	DefaultScryptP = 1
)

// stateFileVersion is the current version of the encrypted state file format.
//
// Version 3 binds every sealed entry to its stream identity (network
// passphrase hash, stream key and schema version) and to a monotonically
// increasing sequence stored beside the ciphertext. Version 1 and 2 files
// (which used the fixed legacy AAD) remain readable and are upgraded in place
// when read.
const stateFileVersion = 3

// stateAAD is the legacy (version 1/2) additional data every sealed entry was
// bound to. It is kept only to decrypt and upgrade old blobs; new entries use
// stateAADFor with their stream identity and sequence.
var stateAAD = []byte("prism.state.v1")

// ErrStateAuthentication reports that a state file could not be
// authenticated.
//
// It means the file was tampered with, truncated, or written with a
// different key: in every case the ciphertext is not what this key sealed.
var ErrStateAuthentication = errors.New("state file: authentication failed")

// ErrStateRollback reports that an encrypted state file moved backwards to an
// older valid blob or snapshot. The operator can accept the rewind explicitly
// with --state-allow-rewind.
var ErrStateRollback = errors.New("encrypted state: rollback detected")

// EncryptedStateOptions configures stream identity binding and rollback
// handling for an EncryptedStateStore.
type EncryptedStateOptions struct {
	// NetworkPassphrase identifies the Stellar network this state belongs to.
	// Its SHA-256 hash is bound into every entry's AAD, so a blob copied from
	// another network fails authentication.
	NetworkPassphrase string
	// AllowRewind permits reading a sequence that moved backwards. It should
	// only be set explicitly (the --state-allow-rewind flag).
	AllowRewind bool
}

// EncryptedStateStoreOptions is kept as an alias for EncryptedStateOptions.
type EncryptedStateStoreOptions = EncryptedStateOptions

// stateAADFor builds the authenticated additional data for a version 3 entry.
// Length-delimited fields keep stream keys and network hashes unambiguous.
func stateAADFor(version, schemaVersion int, networkHash, streamKey string, sequence uint64) []byte {
	return []byte(fmt.Sprintf("prism.state.v%d\x00schema=%d\x00network=%s\x00key=%s\x00seq=%d",
		version, schemaVersion, networkHash, streamKey, sequence))
}

// KeyDescriptor records how the key of a state file was derived.
//
// It is stored in the clear at the top of the file. It describes how to
// reproduce the key, not the key itself, so a file can be read again by
// whoever holds the same secret.
type KeyDescriptor struct {
	// KDF names how the key was derived: "pbkdf2-hmac-sha256", "argon2id",
	// "scrypt" for a passphrase, or the name of the key management service.
	KDF string `json:"kdf"`
	// Iterations is the PBKDF2 work factor. It is zero for non-PBKDF2 keys.
	Iterations int `json:"iterations,omitempty"`
	// Time, Memory, and Threads record Argon2id parameters when KDF is "argon2id".
	Time    uint32 `json:"time,omitempty"`
	Memory  uint32 `json:"memory,omitempty"`
	Threads uint8  `json:"threads,omitempty"`
	// N, R, and P record scrypt parameters when KDF is "scrypt".
	N int `json:"n,omitempty"`
	R int `json:"r,omitempty"`
	P int `json:"p,omitempty"`
	// Salt is the KDF salt. It is empty for a KMS key.
	Salt []byte `json:"salt,omitempty"`
	// Wrapped is the KMS-wrapped data key. It is empty for a passphrase.
	Wrapped []byte `json:"wrapped,omitempty"`
}

// KeySource resolves the key material used to encrypt a state file.
//
// Implementations are provided for an environment variable, a key file and
// cloud key management services.
type KeySource interface {
	// Resolve returns the key for a file that does not exist yet, and the
	// descriptor that records how to reproduce it.
	Resolve(ctx context.Context) (key []byte, desc KeyDescriptor, err error)
	// Restore returns the key for an existing file, given the descriptor
	// read from it.
	Restore(ctx context.Context, desc KeyDescriptor) ([]byte, error)
}

// PassphraseKeySource derives an AES-256 key from a passphrase.
//
// The passphrase is never stored: only the salt, the work factor and the
// derivation name go into the file, so the file says how to reproduce the
// key without giving the key away.
type PassphraseKeySource struct {
	// Passphrase is the secret the key is derived from.
	Passphrase string
	// KDF selects the key derivation function: "pbkdf2-hmac-sha256" (default),
	// "argon2id", or "scrypt".
	KDF string
	// Salt is the KDF salt. When empty, a random 16-byte salt is generated for
	// each new file.
	Salt []byte
	// Iterations is the PBKDF2 work factor. Zero uses
	// DefaultPBKDF2Iterations.
	Iterations int
	// Time, Memory, and Threads configure Argon2id when KDF is "argon2id".
	// Zero values use the corresponding DefaultArgon2* constants.
	Time    uint32
	Memory  uint32
	Threads uint8
	// N, R, and P configure scrypt when KDF is "scrypt".
	// Zero values use the corresponding DefaultScrypt* constants.
	N int
	R int
	P int
	// Rand is the source of randomness for the salt. Nil uses
	// crypto/rand.Reader.
	Rand io.Reader
}

// Resolve implements KeySource.
func (s *PassphraseKeySource) Resolve(ctx context.Context) ([]byte, KeyDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, KeyDescriptor{}, err
	}
	if s.Passphrase == "" {
		return nil, KeyDescriptor{}, errors.New("state key: a passphrase is required")
	}

	salt := s.Salt
	if len(salt) == 0 {
		salt = make([]byte, 16)
		random := s.Rand
		if random == nil {
			random = rand.Reader
		}
		if _, err := io.ReadFull(random, salt); err != nil {
			return nil, KeyDescriptor{}, fmt.Errorf("state key: generating the salt: %w", err)
		}
	}

	kdf := s.KDF
	if kdf == "" {
		kdf = KDFPBKDF2SHA256
	}

	switch kdf {
	case KDFPBKDF2SHA256:
		iterations := s.Iterations
		if iterations <= 0 {
			iterations = DefaultPBKDF2Iterations
		}
		key, err := pbkdf2.Key(sha256.New, s.Passphrase, salt, iterations, 32)
		if err != nil {
			return nil, KeyDescriptor{}, fmt.Errorf("state key: deriving pbkdf2 key: %w", err)
		}
		return key, KeyDescriptor{
			KDF:        KDFPBKDF2SHA256,
			Iterations: iterations,
			Salt:       salt,
		}, nil

	case KDFArgon2id:
		t := s.Time
		if t == 0 {
			t = DefaultArgon2Time
		}
		m := s.Memory
		if m == 0 {
			m = DefaultArgon2MemoryKiB
		}
		p := s.Threads
		if p == 0 {
			p = DefaultArgon2Threads
		}
		key := argon2.IDKey([]byte(s.Passphrase), salt, t, m, p, 32)
		return key, KeyDescriptor{
			KDF:     KDFArgon2id,
			Time:    t,
			Memory:  m,
			Threads: p,
			Salt:    salt,
		}, nil

	case KDFScrypt:
		n := s.N
		if n <= 0 {
			n = DefaultScryptN
		}
		r := s.R
		if r <= 0 {
			r = DefaultScryptR
		}
		p := s.P
		if p <= 0 {
			p = DefaultScryptP
		}
		key, err := scrypt.Key([]byte(s.Passphrase), salt, n, r, p, 32)
		if err != nil {
			return nil, KeyDescriptor{}, fmt.Errorf("state key: deriving scrypt key: %w", err)
		}
		return key, KeyDescriptor{
			KDF:  KDFScrypt,
			N:    n,
			R:    r,
			P:    p,
			Salt: salt,
		}, nil

	default:
		return nil, KeyDescriptor{}, fmt.Errorf("state key: unsupported KDF %q", kdf)
	}
}

// Restore implements KeySource.
func (s *PassphraseKeySource) Restore(ctx context.Context, desc KeyDescriptor) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(desc.Salt) == 0 {
		return nil, errors.New("state key: the file has no salt")
	}

	switch desc.KDF {
	case KDFPBKDF2SHA256:
		if desc.Iterations <= 0 {
			return nil, errors.New("state key: the file has no work factor")
		}
		if desc.Iterations > maxPBKDF2Iterations {
			// A tampered header must not be able to make prism spend minutes
			// deriving a key.
			return nil, fmt.Errorf("state key: the file asks for %d iterations, more than the %d allowed",
				desc.Iterations, maxPBKDF2Iterations)
		}
		key, err := pbkdf2.Key(sha256.New, s.Passphrase, desc.Salt, desc.Iterations, 32)
		if err != nil {
			return nil, fmt.Errorf("state key: deriving pbkdf2 key: %w", err)
		}
		return key, nil

	case KDFArgon2id:
		if desc.Time == 0 || desc.Memory == 0 || desc.Threads == 0 {
			return nil, errors.New("state key: the file has incomplete argon2id parameters")
		}
		if desc.Time > maxArgon2Time || desc.Memory > maxArgon2MemoryKiB || desc.Threads > maxArgon2Threads {
			return nil, fmt.Errorf("state key: argon2id parameters (%d, %d KiB, %d) exceed maximums",
				desc.Time, desc.Memory, desc.Threads)
		}
		return argon2.IDKey([]byte(s.Passphrase), desc.Salt, desc.Time, desc.Memory, desc.Threads, 32), nil

	case KDFScrypt:
		if desc.N <= 1 || desc.R <= 0 || desc.P <= 0 {
			return nil, errors.New("state key: the file has incomplete scrypt parameters")
		}
		if desc.N > maxScryptN || desc.R > maxScryptR || desc.P > maxScryptP {
			return nil, fmt.Errorf("state key: scrypt parameters (N=%d, r=%d, p=%d) exceed maximums",
				desc.N, desc.R, desc.P)
		}
		key, err := scrypt.Key([]byte(s.Passphrase), desc.Salt, desc.N, desc.R, desc.P, 32)
		if err != nil {
			return nil, fmt.Errorf("state key: deriving scrypt key: %w", err)
		}
		return key, nil

	default:
		return nil, fmt.Errorf("state key: the file was written with %q, not a passphrase", desc.KDF)
	}
}

// KDF parameter upper bounds to prevent DoS via tampered state headers.
const (
	maxPBKDF2Iterations        = 10_000_000
	maxArgon2Time       uint32 = 32
	maxArgon2MemoryKiB  uint32 = 1024 * 1024
	maxArgon2Threads    uint8  = 64
	maxScryptN                 = 1 << 20
	maxScryptR                 = 32
	maxScryptP                 = 16
)

// KMSKeySource derives the key of a state file from a key management
// service.
//
// The service generates a data key once, when the file is created, and the
// wrapped form of that key is stored in the file. Reading the file again
// unwraps it, so the plaintext key is never written to disk.
type KMSKeySource struct {
	// Client talks to the key management service.
	Client KMSClient
}

// Resolve implements KeySource.
func (s *KMSKeySource) Resolve(ctx context.Context) ([]byte, KeyDescriptor, error) {
	if err := ctx.Err(); err != nil {
		return nil, KeyDescriptor{}, err
	}
	if s.Client == nil {
		return nil, KeyDescriptor{}, errors.New("state key: a key management client is required")
	}
	plaintext, wrapped, err := s.Client.GenerateDataKey(ctx)
	if err != nil {
		return nil, KeyDescriptor{}, err
	}
	if len(plaintext) != 32 {
		return nil, KeyDescriptor{}, fmt.Errorf("state key: the key management service returned a %d byte key, want 32",
			len(plaintext))
	}
	desc := KeyDescriptor{KDF: s.Client.Name(), Wrapped: wrapped}
	return plaintext, desc, nil
}

// Restore implements KeySource.
func (s *KMSKeySource) Restore(ctx context.Context, desc KeyDescriptor) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.Client == nil {
		return nil, errors.New("state key: a key management client is required")
	}
	if desc.KDF != s.Client.Name() {
		return nil, fmt.Errorf("state key: the file was written with %q, not %q", desc.KDF, s.Client.Name())
	}
	if len(desc.Wrapped) == 0 {
		return nil, errors.New("state key: the file has no wrapped key")
	}
	key, err := s.Client.DecryptDataKey(ctx, desc.Wrapped)
	if err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("state key: the key management service returned a %d byte key, want 32", len(key))
	}
	return key, nil
}

// stateHeader is the first line of an encrypted state file.
//
// It is not secret: it says how the key was derived, so the file can be
// read again. It is not trusted either: the work factor is bounded when it
// is read, and the entries themselves are authenticated.
type stateHeader struct {
	Version int           `json:"version"`
	Alg     string        `json:"alg"`
	Key     KeyDescriptor `json:"key"`
}

// stateEnvelope is one encrypted entry of an encrypted state file.
//
// Sequence, StreamKey, NetworkHash and SchemaVersion are stored beside the
// ciphertext so the AAD can be reconstructed before decryption. They are all
// authenticated: changing any of them makes gcm.Open fail.
type stateEnvelope struct {
	Version       int    `json:"version"`
	Nonce         string `json:"nonce"`
	Ciphertext    string `json:"ciphertext"`
	Sequence      uint64 `json:"sequence,omitempty"`
	StreamKey     string `json:"stream_key,omitempty"`
	NetworkHash   string `json:"network_hash,omitempty"`
	SchemaVersion int    `json:"schema_version,omitempty"`
}

// EncryptedStateStore keeps cursor metadata in an encrypted file.
//
// It is the same journal as the plaintext one — one checkpoint per line,
// rewritten in place by the pruner — with every entry sealed under
// AES-256-GCM. The key never touches the disk: it comes from a passphrase,
// a key file or a key management service, and only the parameters needed
// to reproduce it are written to the file.
//
// Every entry gets its own nonce, drawn from the system randomness source.
// GCM's security rests on a nonce never repeating under one key, and a
// random 96-bit nonce makes a repeat vanishingly unlikely even for a file
// that is written many times.
//
// A file that was tampered with, truncated or written with a different key
// fails to authenticate, and is reported as such rather than being read as
// if it were intact.
type EncryptedStateStore struct {
	path   string
	source KeySource

	// NetworkPassphrase is hashed into each entry's AAD. Changing it makes
	// existing entries fail authentication, which is what binds a state blob
	// to its network.
	NetworkPassphrase string
	// AllowRewind accepts a sequence that moves backwards instead of
	// refusing the read (the --state-allow-rewind flag).
	AllowRewind bool

	mu          sync.Mutex
	key         []byte
	desc        KeyDescriptor
	initialised bool
	// highWater is the highest sequence observed in this store instance. It
	// catches a live process being handed an older snapshot.
	highWater uint64
}

// NewEncryptedStateStore returns a store backed by the file at path and
// encrypted with the key the source resolves.
//
// The file itself is created by the first append. The parent directory must
// already exist, for the same reason the plaintext store insists on it: a
// typo in the path should be reported now, not hours into a run.
func NewEncryptedStateStore(path string, source KeySource) (*EncryptedStateStore, error) {
	return NewEncryptedStateStoreWithOptions(path, source, EncryptedStateOptions{})
}

// NewEncryptedStateStoreWithOptions returns an EncryptedStateStore configured
// with stream identity and rollback options.
func NewEncryptedStateStoreWithOptions(path string, source KeySource, opts EncryptedStateOptions) (*EncryptedStateStore, error) {
	if path == "" {
		return nil, errors.New("encrypted state: a file path is required")
	}
	if source == nil {
		return nil, errors.New("encrypted state: a key source is required")
	}
	dir := filepath.Dir(path)
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("encrypted state directory %s: %w", dir, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("encrypted state directory %s is not a directory", dir)
	}
	return &EncryptedStateStore{
		path:              path,
		source:            source,
		NetworkPassphrase: opts.NetworkPassphrase,
		AllowRewind:       opts.AllowRewind,
	}, nil
}

// Path returns the file the store writes to.
func (s *EncryptedStateStore) Path() string { return s.path }

// SetNetworkPassphrase sets the network identity bound into entries.
func (s *EncryptedStateStore) SetNetworkPassphrase(passphrase string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.NetworkPassphrase = passphrase
}

// SetAllowRewind controls whether a backwards sequence is accepted.
func (s *EncryptedStateStore) SetAllowRewind(allow bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.AllowRewind = allow
}

func (s *EncryptedStateStore) networkHash() string {
	sum := sha256.Sum256([]byte(s.NetworkPassphrase))
	return fmt.Sprintf("%x", sum[:])
}

func (s *EncryptedStateStore) rollbackError(detail string) error {
	return fmt.Errorf("%w: %s %s; pass --state-allow-rewind to accept an older state", ErrStateRollback, s.path, detail)
}

// prepareAppendSequenceLocked returns the next journal sequence. Legacy files
// are upgraded first so their entries get sequences. If the file is older than
// what this store has already observed, the append is refused as a rollback
// unless rewinding was allowed.
func (s *EncryptedStateStore) prepareAppendSequenceLocked() (uint64, error) {
	info, err := os.Stat(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return 1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("opening encrypted state file %s: %w", s.path, err)
	}
	if info.Size() == 0 {
		return 1, nil
	}
	f, err := os.Open(s.path)
	if err != nil {
		return 0, fmt.Errorf("opening encrypted state file %s: %w", s.path, err)
	}
	defer func() { _ = f.Close() }()
	reader := newLineReader(f)
	headerLine, err := reader.next()
	if errors.Is(err, errNoLine) || errors.Is(err, os.ErrNotExist) {
		return 1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("reading encrypted state file %s: %w", s.path, err)
	}
	var header stateHeader
	if err := json.Unmarshal(headerLine, &header); err != nil {
		return 0, fmt.Errorf("encrypted state file %s is not a prism state file: %w", s.path, err)
	}
	if header.Version < stateFileVersion {
		// Read/upgrade the legacy entries so they receive fresh sequences.
		if _, err := s.readEntries(); err != nil {
			return 0, err
		}
		return s.highWater + 1, nil
	}
	var maxSeq uint64
	for {
		line, err := reader.next()
		if errors.Is(err, errNoLine) || errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("reading encrypted state file %s: %w", s.path, err)
		}
		var env stateEnvelope
		if err := json.Unmarshal(line, &env); err != nil {
			return 0, fmt.Errorf("encrypted state file %s has an unreadable entry: %w", s.path, err)
		}
		if env.Sequence > maxSeq {
			maxSeq = env.Sequence
		}
	}
	if maxSeq < s.highWater && !s.AllowRewind {
		return 0, s.rollbackError(fmt.Sprintf("moved backwards (highest seen %d, file has %d)", s.highWater, maxSeq))
	}
	s.highWater = maxSeq
	return maxSeq + 1, nil
}

// Append records one checkpoint.
//
// The entry is appended as a single line, so a crash can lose at most the
// line being written and never corrupts the entries before it.
func (s *EncryptedStateStore) Append(ctx context.Context, meta CursorMetadata) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if meta.RecordedAt.IsZero() {
		meta.RecordedAt = time.Now().UTC()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureKey(ctx); err != nil {
		return err
	}
	line, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("encoding cursor metadata: %w", err)
	}
	sequence, err := s.prepareAppendSequenceLocked()
	if err != nil {
		return err
	}
	sealed, err := s.seal(line, meta.Key, sequence)
	if err != nil {
		return err
	}
	sealed = append(sealed, '\n')

	f, err := os.OpenFile(s.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("opening encrypted state file %s: %w", s.path, err)
	}
	if _, err := f.Write(sealed); err != nil {
		closeErr := f.Close()
		return errors.Join(
			fmt.Errorf("writing encrypted state file %s: %w", s.path, err),
			closeErr)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing encrypted state file %s: %w", s.path, err)
	}
	s.highWater = sequence
	return nil
}

// Latest returns the most recent checkpoint recorded for key.
//
// A missing file is not an error: it simply holds no checkpoints.
func (s *EncryptedStateStore) Latest(ctx context.Context, key string) (CursorMetadata, bool, error) {
	if err := ctx.Err(); err != nil {
		return CursorMetadata{}, false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureKey(ctx); err != nil {
		return CursorMetadata{}, false, err
	}
	entries, err := s.readEntries()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return CursorMetadata{}, false, nil
		}
		return CursorMetadata{}, false, err
	}

	var (
		latest CursorMetadata
		found  bool
	)
	for _, entry := range entries {
		if entry.meta.Key != key {
			continue
		}
		latest = entry.meta
		found = true
	}
	return latest, found, nil
}

// Entries returns every checkpoint recorded for key, oldest first.
//
// It reads and decrypts the whole journal, so it is meant for inspection
// and for tests rather than for the streaming path.
func (s *EncryptedStateStore) Entries(ctx context.Context, key string) ([]CursorMetadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureKey(ctx); err != nil {
		return nil, err
	}
	entries, err := s.readEntries()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}

	var out []CursorMetadata
	for _, entry := range entries {
		if entry.meta.Key == key {
			out = append(out, entry.meta)
		}
	}
	return out, nil
}

// Prune rewrites the file, keeping the entries the policy calls for.
//
// The rewrite is atomic: the new content is written to a temporary file in
// the same directory and renamed over the old one, so a reader either sees
// the whole old file or the whole new one.
func (s *EncryptedStateStore) Prune(ctx context.Context, policy PrunePolicy) (PruneStats, error) {
	if err := ctx.Err(); err != nil {
		return PruneStats{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.ensureKey(ctx); err != nil {
		return PruneStats{}, err
	}
	entries, err := s.readEntries()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PruneStats{}, nil
		}
		return PruneStats{}, err
	}

	// The counts are taken first, so the rewrite can keep the newest
	// entries of every key without holding the whole journal in memory.
	counts := make(map[string]int)
	for _, entry := range entries {
		if expired(entry.meta, policy.Cutoff) {
			continue
		}
		counts[entry.meta.Key]++
	}

	stats := PruneStats{}
	seen := make(map[string]int)
	var kept [][]byte
	for _, entry := range entries {
		if expired(entry.meta, policy.Cutoff) {
			stats.Removed++
			continue
		}
		index := seen[entry.meta.Key]
		seen[entry.meta.Key] = index + 1
		if policy.Keep > 0 && index < counts[entry.meta.Key]-policy.Keep {
			stats.Removed++
			continue
		}
		kept = append(kept, entry.line)
		stats.Kept++
	}

	if err := s.rewrite(kept); err != nil {
		return PruneStats{}, err
	}
	return stats, nil
}

// stateEntry is one decrypted checkpoint and the line it came from.
type stateEntry struct {
	meta CursorMetadata
	line []byte
}

// rewrite replaces the file with the header and the given entries.
//
// The entries are already sealed, so the rewrite does not have to decrypt
// and re-encrypt them: what was written is what is kept.
func (s *EncryptedStateStore) rewrite(entries [][]byte) error {
	mode := os.FileMode(0o600)
	if info, err := os.Stat(s.path); err == nil {
		mode = info.Mode().Perm()
	}

	tmp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".prune-*")
	if err != nil {
		return fmt.Errorf("creating temporary encrypted state file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		// A no-op once the rename succeeded; the point is to clean up
		// after a failure.
		_ = os.Remove(tmpName)
	}()

	header, err := s.headerLine()
	if err != nil {
		closeErr := tmp.Close()
		return errors.Join(err, closeErr)
	}
	if _, err := tmp.Write(header); err != nil {
		closeErr := tmp.Close()
		return errors.Join(fmt.Errorf("writing temporary encrypted state file: %w", err), closeErr)
	}
	for _, entry := range entries {
		if _, err := tmp.Write(entry); err != nil {
			closeErr := tmp.Close()
			return errors.Join(fmt.Errorf("writing temporary encrypted state file: %w", err), closeErr)
		}
		// The entries are stored one per line, and the line they came
		// from had its newline trimmed away.
		if _, err := tmp.Write([]byte{'\n'}); err != nil {
			closeErr := tmp.Close()
			return errors.Join(fmt.Errorf("writing temporary encrypted state file: %w", err), closeErr)
		}
	}
	if err := tmp.Sync(); err != nil {
		closeErr := tmp.Close()
		return errors.Join(fmt.Errorf("syncing temporary encrypted state file: %w", err), closeErr)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing temporary encrypted state file: %w", err)
	}
	if err := os.Chmod(tmpName, mode); err != nil {
		return fmt.Errorf("setting permissions on temporary encrypted state file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replacing encrypted state file %s: %w", s.path, err)
	}
	if err := syncDirForRename(filepath.Dir(s.path)); err != nil {
		return fmt.Errorf("syncing encrypted state directory for %s: %w", s.path, err)
	}
	var maxSeq uint64
	for _, entry := range entries {
		var env stateEnvelope
		if err := json.Unmarshal(entry, &env); err == nil && env.Sequence > maxSeq {
			maxSeq = env.Sequence
		}
	}
	s.highWater = maxSeq
	return nil
}

// headerLine returns the header of the file as it is written.
func (s *EncryptedStateStore) headerLine() ([]byte, error) {
	header := stateHeader{
		Version: stateFileVersion,
		Alg:     "aes-256-gcm",
		Key:     s.desc,
	}
	b, err := json.Marshal(header)
	if err != nil {
		return nil, fmt.Errorf("encoding encrypted state header: %w", err)
	}
	return append(b, '\n'), nil
}

// ensureKey resolves the key, reading the header of an existing file or
// creating one for a new file.
//
// The caller holds the lock.
func (s *EncryptedStateStore) ensureKey(ctx context.Context) error {
	if s.initialised {
		return nil
	}

	desc, found, err := s.readHeader()
	if err != nil {
		return err
	}
	if found {
		key, err := s.source.Restore(ctx, desc)
		if err != nil {
			return err
		}
		if len(key) != 32 {
			return fmt.Errorf("encrypted state: the key is %d bytes, want 32", len(key))
		}
		s.key = key
		s.desc = desc
		s.initialised = true
		return nil
	}

	key, desc, err := s.source.Resolve(ctx)
	if err != nil {
		return err
	}
	if len(key) != 32 {
		return fmt.Errorf("encrypted state: the key is %d bytes, want 32", len(key))
	}
	s.key = key
	s.desc = desc
	s.initialised = true
	return s.writeHeader()
}

// readHeader reads the header of the file.
//
// The second result is false when the file does not exist yet or is empty.
func (s *EncryptedStateStore) readHeader() (KeyDescriptor, bool, error) {
	f, err := os.Open(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return KeyDescriptor{}, false, nil
		}
		return KeyDescriptor{}, false, fmt.Errorf("opening encrypted state file %s: %w", s.path, err)
	}
	defer func() {
		_ = f.Close()
	}()

	reader := newLineReader(f)
	line, err := reader.next()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errNoLine) {
			return KeyDescriptor{}, false, nil
		}
		return KeyDescriptor{}, false, fmt.Errorf("reading encrypted state file %s: %w", s.path, err)
	}
	if len(line) == 0 {
		return KeyDescriptor{}, false, nil
	}

	var header stateHeader
	if err := json.Unmarshal(line, &header); err != nil {
		return KeyDescriptor{}, false, fmt.Errorf(
			"encrypted state file %s is not a prism state file: %w", s.path, err)
	}
	if header.Version < 1 || header.Version > stateFileVersion {
		return KeyDescriptor{}, false, fmt.Errorf(
			"encrypted state file %s has version %d, want 1..%d", s.path, header.Version, stateFileVersion)
	}
	if header.Alg != "aes-256-gcm" {
		return KeyDescriptor{}, false, fmt.Errorf(
			"encrypted state file %s uses %q, want aes-256-gcm", s.path, header.Alg)
	}
	return header.Key, true, nil
}

// writeHeader writes the header of a new file.
//
// The file is created exclusively, so two processes opening the same new
// state file cannot both write a header: the loser reads the winner's.
func (s *EncryptedStateStore) writeHeader() error {
	header, err := s.headerLine()
	if err != nil {
		return err
	}

	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			// Somebody else created the file first. Its header is the one
			// that counts.
			desc, found, readErr := s.readHeader()
			if readErr != nil {
				return readErr
			}
			if !found {
				return fmt.Errorf("encrypted state file %s was created without a header", s.path)
			}
			key, restoreErr := s.source.Restore(context.Background(), desc)
			if restoreErr != nil {
				return restoreErr
			}
			if len(key) != 32 {
				return fmt.Errorf("encrypted state: the key is %d bytes, want 32", len(key))
			}
			s.key = key
			s.desc = desc
			return nil
		}
		return fmt.Errorf("creating encrypted state file %s: %w", s.path, err)
	}
	if _, err := f.Write(header); err != nil {
		closeErr := f.Close()
		return errors.Join(fmt.Errorf("writing encrypted state file %s: %w", s.path, err), closeErr)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing encrypted state file %s: %w", s.path, err)
	}
	return nil
}

// readEntries reads and decrypts every entry of the file.
//
// The header is skipped: it describes the file rather than being one of
// its checkpoints. Version 1/2 files are decrypted with the legacy AAD and
// upgraded in place to version 3. Version 3 entries are checked for their
// stream identity and for a monotonically increasing sequence; a backward
// move is reported as ErrStateRollback unless AllowRewind is set.
func (s *EncryptedStateStore) readEntries() ([]stateEntry, error) {
	f, err := os.Open(s.path)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = f.Close()
	}()

	reader := newLineReader(f)
	headerLine, err := reader.next()
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, errNoLine) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading encrypted state file %s: %w", s.path, err)
	}
	var header stateHeader
	if err := json.Unmarshal(headerLine, &header); err != nil {
		return nil, fmt.Errorf("encrypted state file %s is not a prism state file: %w", s.path, err)
	}
	if header.Version < 1 || header.Version > stateFileVersion {
		return nil, fmt.Errorf("encrypted state file %s has version %d, want 1..%d", s.path, header.Version, stateFileVersion)
	}
	legacy := header.Version < stateFileVersion

	var (
		entries     []stateEntry
		previousSeq uint64
		maxSeq      uint64
		lastKeySeq  = make(map[string]uint64)
	)

	for {
		line, err := reader.next()
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errNoLine) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("reading encrypted state file %s: %w", s.path, err)
		}
		plain, env, err := s.openEnvelope(line, header.Version)
		if err != nil {
			return nil, err
		}
		var meta CursorMetadata
		if err := json.Unmarshal(plain, &meta); err != nil {
			return nil, fmt.Errorf("decoding cursor metadata in %s: %w", s.path, err)
		}
		if !legacy {
			if env.Version != stateFileVersion {
				return nil, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: entry version %d, want %d",
					ErrStateAuthentication, s.path, env.Version, stateFileVersion)
			}
			if env.StreamKey != meta.Key {
				return nil, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: entry bound to stream key %q but carrying key %q",
					ErrStateAuthentication, s.path, env.StreamKey, meta.Key)
			}
			if env.Sequence == 0 {
				return nil, s.rollbackError("has an entry with sequence 0")
			}
			if !s.AllowRewind {
				if env.Sequence <= previousSeq {
					return nil, s.rollbackError(fmt.Sprintf("sequence moved backwards (previous %d, got %d)", previousSeq, env.Sequence))
				}
				if previousForKey, ok := lastKeySeq[meta.Key]; ok && env.Sequence <= previousForKey {
					return nil, s.rollbackError(fmt.Sprintf("sequence for key %q moved backwards (previous %d, got %d)", meta.Key, previousForKey, env.Sequence))
				}
			}
			previousSeq = env.Sequence
			lastKeySeq[meta.Key] = env.Sequence
			if env.Sequence > maxSeq {
				maxSeq = env.Sequence
			}
		}
		entries = append(entries, stateEntry{meta: meta, line: line})
	}

	if legacy {
		if len(entries) == 0 {
			return entries, nil
		}
		metas := make([]CursorMetadata, len(entries))
		for i, entry := range entries {
			metas[i] = entry.meta
		}
		if err := s.writeSealed(metas); err != nil {
			return nil, err
		}
		// Reload the upgraded file, now version 3 with fresh sequences.
		return s.readEntries()
	}

	if maxSeq < s.highWater && !s.AllowRewind {
		return nil, s.rollbackError(fmt.Sprintf("moved backwards (highest seen %d, file has %d)", s.highWater, maxSeq))
	}
	s.highWater = maxSeq
	return entries, nil
}

// seal encrypts one entry under the store's key, bound to its stream key and
// sequence.
func (s *EncryptedStateStore) seal(plaintext []byte, streamKey string, sequence uint64) ([]byte, error) {
	gcm, err := s.gcm()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generating a nonce: %w", err)
	}
	networkHash := s.networkHash()
	aad := stateAADFor(stateFileVersion, stateFileVersion, networkHash, streamKey, sequence)
	sealed := gcm.Seal(nil, nonce, plaintext, aad)
	envelope := stateEnvelope{
		Version:       stateFileVersion,
		Nonce:         base64.StdEncoding.EncodeToString(nonce),
		Ciphertext:    base64.StdEncoding.EncodeToString(sealed),
		Sequence:      sequence,
		StreamKey:     streamKey,
		NetworkHash:   networkHash,
		SchemaVersion: stateFileVersion,
	}
	b, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("encoding encrypted state entry: %w", err)
	}
	return b, nil
}

// openEnvelope decrypts one entry and returns its plaintext and envelope.
// Legacy entries (header version 1/2) authenticate with the old fixed AAD;
// version 3 entries authenticate with their stream identity and sequence.
func (s *EncryptedStateStore) openEnvelope(line []byte, headerVersion int) ([]byte, stateEnvelope, error) {
	var envelope stateEnvelope
	if err := json.Unmarshal(line, &envelope); err != nil {
		return nil, envelope, fmt.Errorf("encrypted state file %s has an unreadable entry: %w", s.path, err)
	}
	nonce, err := base64.StdEncoding.DecodeString(envelope.Nonce)
	if err != nil {
		return nil, envelope, fmt.Errorf("encrypted state file %s has an unreadable nonce: %w", s.path, err)
	}
	ciphertext, err := base64.StdEncoding.DecodeString(envelope.Ciphertext)
	if err != nil {
		return nil, envelope, fmt.Errorf("encrypted state file %s has unreadable ciphertext: %w", s.path, err)
	}

	gcm, err := s.gcm()
	if err != nil {
		return nil, envelope, err
	}
	if headerVersion < stateFileVersion {
		// True legacy entries use the old constant AAD. A file whose header
		// was downgraded from a newer version still carries version 3
		// envelopes; try the authenticated v3 path as a fallback.
		if plaintext, err := gcm.Open(nil, nonce, ciphertext, stateAAD); err == nil {
			return plaintext, envelope, nil
		}
		if envelope.Version == stateFileVersion && envelope.SchemaVersion == stateFileVersion {
			if envelope.NetworkHash != s.networkHash() {
				return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key or network identity",
					ErrStateAuthentication, s.path)
			}
			aad := stateAADFor(envelope.Version, envelope.SchemaVersion, envelope.NetworkHash, envelope.StreamKey, envelope.Sequence)
			if plaintext, err := gcm.Open(nil, nonce, ciphertext, aad); err == nil {
				return plaintext, envelope, nil
			}
		}
		return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: %w",
			ErrStateAuthentication, s.path, errors.New("ciphertext authentication failed"))
	}

	if envelope.Version != stateFileVersion {
		return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: entry version %d, want %d",
			ErrStateAuthentication, s.path, envelope.Version, stateFileVersion)
	}
	if envelope.SchemaVersion != stateFileVersion {
		return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: schema version %d, want %d",
			ErrStateAuthentication, s.path, envelope.SchemaVersion, stateFileVersion)
	}
	if envelope.NetworkHash != s.networkHash() {
		return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key or network identity",
			ErrStateAuthentication, s.path)
	}
	aad := stateAADFor(envelope.Version, envelope.SchemaVersion, envelope.NetworkHash, envelope.StreamKey, envelope.Sequence)
	plaintext, err := gcm.Open(nil, nonce, ciphertext, aad)
	if err != nil {
		return nil, envelope, fmt.Errorf("%w: %s was tampered with, truncated, or written with a different key: %w",
			ErrStateAuthentication, s.path, err)
	}
	return plaintext, envelope, nil
}

// gcm returns the AEAD the store encrypts with.
func (s *EncryptedStateStore) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(s.key)
	if err != nil {
		return nil, fmt.Errorf("encrypted state: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("encrypted state: %w", err)
	}
	return gcm, nil
}

// errNoLine reports that a reader has no more lines.
var errNoLine = errors.New("no more lines")

// lineReader reads a file one line at a time.
//
// The lines of a state file are sealed entries, which are longer than the
// JSON they carry, so the scanner is given room for them.
type lineReader struct {
	scanner *bufio.Scanner
}

// newLineReader returns a reader over r.
func newLineReader(r io.Reader) *lineReader {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, bufio.MaxScanTokenSize), maxMetadataLine)
	return &lineReader{scanner: scanner}
}

// next returns the next non-empty line, trimmed of its surrounding space.
//
// It returns errNoLine once the file is exhausted.
func (r *lineReader) next() ([]byte, error) {
	for r.scanner.Scan() {
		line := bytes.TrimSpace(r.scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		return append([]byte(nil), line...), nil
	}
	if err := r.scanner.Err(); err != nil {
		return nil, err
	}
	return nil, errNoLine
}
