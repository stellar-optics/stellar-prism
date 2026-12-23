package state_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

func TestRedisMetadataStoreAllAndReplace(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, err := state.NewRedisMetadataStore(newMemRedisClient(newTestClock()), "prism:cursor:events")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 0).UTC()
	for i, key := range []string{"a", "b", "a"} {
		if err := store.Append(ctx, stream.CursorMetadata{Key: key, Cursor: key + "-cursor", Ledger: uint32(i + 1), RecordedAt: at}); err != nil {
			t.Fatal(err)
		}
	}
	all, err := store.All(ctx)
	if err != nil || len(all) != 3 || all[2].Ledger != 3 {
		t.Fatalf("All() = %v, %v; want all three checkpoints oldest first", all, err)
	}

	want := []stream.CursorMetadata{{Key: "c", Cursor: "c-cursor", Ledger: 9, RecordedAt: at}}
	if err := store.Replace(ctx, want); err != nil {
		t.Fatalf("Replace() error = %v", err)
	}
	if got, err := store.All(ctx); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("All() after Replace = %v, %v; want %v", got, err, want)
	}

	if err := store.Replace(ctx, nil); err != nil {
		t.Fatalf("Replace(nil) error = %v", err)
	}
	if got, err := store.All(ctx); err != nil || len(got) != 0 {
		t.Errorf("All() after emptying = %v, %v; want nothing", got, err)
	}
	if _, found, err := store.Latest(ctx, "c"); err != nil || found {
		t.Errorf("Latest(c) found = %v, %v; want the key gone", found, err)
	}
}
