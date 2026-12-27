package stream

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func v3Source(pass string) KeySource {
	return &PassphraseKeySource{Passphrase: pass, Iterations: 1000}
}

func v3Meta(key, cursor string, ledger uint32) CursorMetadata {
	return CursorMetadata{Key: key, Cursor: cursor, Ledger: ledger, RecordedAt: time.Unix(1700000000, 0).UTC()}
}

func TestEncryptedStateBindsIdentityAndRejectsSwaps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.enc")
	store, err := NewEncryptedStateStoreWithOptions(path, v3Source("pw"), EncryptedStateOptions{NetworkPassphrase: "Test SDF Network ; September 2015"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Append(ctx, v3Meta("stream-a", "a1", 1)); err != nil {
		t.Fatal(err)
	}
	if err := store.Append(ctx, v3Meta("stream-b", "b1", 2)); err != nil {
		t.Fatal(err)
	}

	// A store configured for another network must not decrypt the entries.
	otherNet, err := NewEncryptedStateStoreWithOptions(path, v3Source("pw"), EncryptedStateOptions{NetworkPassphrase: "Public Global Stellar Network ; September 2015"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := otherNet.Latest(ctx, "stream-a"); !errors.Is(err, ErrStateAuthentication) {
		t.Fatalf("wrong network error = %v, want ErrStateAuthentication", err)
	}

	// Swap the stream key of the second envelope: the AAD no longer matches.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want header + 2 entries", len(lines))
	}
	var first, second stateEnvelope
	if err := json.Unmarshal([]byte(lines[1]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[2]), &second); err != nil {
		t.Fatal(err)
	}
	second.StreamKey = first.StreamKey
	swapped, _ := json.Marshal(second)
	lines[2] = string(swapped)
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewEncryptedStateStoreWithOptions(path, v3Source("pw"), EncryptedStateOptions{NetworkPassphrase: "Test SDF Network ; September 2015"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := reopened.Latest(ctx, "stream-b"); !errors.Is(err, ErrStateAuthentication) {
		t.Fatalf("swapped blob error = %v, want ErrStateAuthentication", err)
	}
}

func TestEncryptedStateDetectsRollbackUnlessAllowed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.enc")
	store, err := NewEncryptedStateStoreWithOptions(path, v3Source("pw"), EncryptedStateOptions{NetworkPassphrase: "testnet"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Append(ctx, v3Meta("stream-a", "a1", 1)); err != nil {
		t.Fatal(err)
	}
	older, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Append(ctx, v3Meta("stream-a", "a2", 2)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, older, 0o600); err != nil {
		t.Fatal(err)
	}

	_, _, err = store.Latest(ctx, "stream-a")
	if !errors.Is(err, ErrStateRollback) {
		t.Fatalf("rollback error = %v, want ErrStateRollback", err)
	}
	if !strings.Contains(err.Error(), "--state-allow-rewind") {
		t.Fatalf("rollback error %q does not mention --state-allow-rewind", err)
	}
	if err := store.Append(ctx, v3Meta("stream-a", "a3", 3)); err == nil {
		t.Fatal("append after rollback succeeded, want error")
	}

	store.SetAllowRewind(true)
	latest, ok, err := store.Latest(ctx, "stream-a")
	if err != nil || !ok || latest.Cursor != "a1" {
		t.Fatalf("Latest with allow rewind = %v, %v, %v; want a1", latest, ok, err)
	}
	if err := store.Append(ctx, v3Meta("stream-a", "a2", 2)); err != nil {
		t.Fatalf("append with allow rewind: %v", err)
	}
}

func TestEncryptedStateUpgradesLegacyV1Blobs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.enc")
	store, err := NewEncryptedStateStore(path, v3Source("pw"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ensureKey(ctx); err != nil {
		t.Fatal(err)
	}
	gcm, err := store.gcm()
	if err != nil {
		t.Fatal(err)
	}
	header, err := json.Marshal(stateHeader{Version: 1, Alg: "aes-256-gcm", Key: store.desc})
	if err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	buf.Write(header)
	buf.WriteByte('\n')
	for _, meta := range []CursorMetadata{v3Meta("s", "c1", 10), v3Meta("s", "c2", 11)} {
		plain, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		nonce := make([]byte, gcm.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			t.Fatal(err)
		}
		sealed := gcm.Seal(nil, nonce, plain, stateAAD)
		env, err := json.Marshal(stateEnvelope{Version: 1, Nonce: base64.StdEncoding.EncodeToString(nonce), Ciphertext: base64.StdEncoding.EncodeToString(sealed)})
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(env)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(path, []byte(buf.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	reopened, err := NewEncryptedStateStore(path, v3Source("pw"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Entries(ctx, "s")
	if err != nil || len(got) != 2 || got[0].Cursor != "c1" || got[1].Cursor != "c2" {
		t.Fatalf("Entries() = %v, %v; want c1, c2", got, err)
	}
	upgraded, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	firstLine := strings.SplitN(string(upgraded), "\n", 2)[0]
	var head stateHeader
	if err := json.Unmarshal([]byte(firstLine), &head); err != nil {
		t.Fatal(err)
	}
	if head.Version != stateFileVersion {
		t.Fatalf("upgraded header version = %d, want %d", head.Version, stateFileVersion)
	}
	lines := strings.Split(strings.TrimSpace(string(upgraded)), "\n")
	var env stateEnvelope
	if err := json.Unmarshal([]byte(lines[1]), &env); err != nil {
		t.Fatal(err)
	}
	if env.Sequence == 0 || env.StreamKey != "s" || env.NetworkHash == "" || env.SchemaVersion != stateFileVersion {
		t.Fatalf("upgraded entry missing identity fields: %+v", env)
	}
}
