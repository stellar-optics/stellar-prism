package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
	redisstate "github.com/stellar-optics/stellar-prism/pkg/state"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// cursorState owns the optional cursor metadata file and the background
// pruner that keeps it bounded.
//
// The file is a journal of checkpoints: one line per emitted page. Left
// alone it grows for as long as the stream runs, which is why the pruner
// exists — the metadata has to be compacted while the stream is still going,
// not only when it stops.
type cursorState struct {
	store      stream.MetadataStore
	pruner     *stream.Pruner
	key        string
	cursor     string
	closeStore func() error
}

// stateKey builds the key that identifies a stream inside the cursor
// metadata file.
//
// Two runs share a key only when they watch the same thing, so a recorded
// cursor is never applied to a different set of filters. Empty parts are
// dropped, which keeps the key stable whether or not a filter was given.
func stateKey(parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			continue
		}
		kept = append(kept, part)
	}
	return strings.Join(kept, "|")
}

// filterPart renders one filter of a state key. An unused filter contributes
// nothing, so a stream without filters is keyed by its name alone.
func filterPart(name string, values []string) string {
	if len(values) == 0 {
		return ""
	}
	return name + "=" + strings.Join(values, ",")
}

// eventsStateKey identifies an event stream by its filters.
func eventsStateKey(contractIDs, topics, eventTypes []string, extraFilters ...string) string {
	parts := []string{
		filterPart("contract", contractIDs),
		filterPart("topic", topics),
		filterPart("type", eventTypes),
	}
	parts = append(parts, extraFilters...)
	return stateKey(append([]string{"events"}, parts...)...)
}

// isJournalState reports whether the flags ask for a journal-style state
// file: resuming a journal, pruning by age, encryption, a lease, or a .jsonl
// file. When --resume is passed against an existing structured StateFile JSON
// document (e.g. state.json), keep using StateFile so rewound state files
// resume seamlessly.
func isJournalState(sf *streamFlags) bool {
	if sf.pruneMaxAge > 0 ||
		sf.statePassphraseEnv != "" ||
		sf.statePassphraseFile != "" ||
		sf.stateKMSProvider != "" ||
		sf.stateKMSKeyID != "" ||
		sf.stateAllowRewind ||
		sf.haLeaseFile != "" ||
		sf.haBackend != "" ||
		strings.HasSuffix(sf.stateFile, ".jsonl") {
		return true
	}
	if sf.resume {
		return !stream.IsStateFileDocument(sf.stateFile)
	}
	return false
}

func redisClientOptions(sf *streamFlags) redisstate.RedisOptions {
	if sf == nil {
		return redisstate.RedisOptions{}
	}
	return redisstate.RedisOptions{
		CAFile:             sf.stateRedisCA,
		CertFile:           sf.stateRedisCert,
		KeyFile:            sf.stateRedisKeyFile,
		SentinelAddrs:      sf.stateRedisSentinels,
		SentinelMasterName: sf.stateRedisSentinelMaster,
		Cluster:            sf.stateRedisCluster,
		Timeout:            sf.stateRedisTimeout,
		PoolSize:           sf.stateRedisPoolSize,
		IdleTimeout:        sf.stateRedisIdleTimeout,
	}
}

// openRedisState connects to Redis and returns a metadata store backed by
// it, along with a function that closes the connection.
var openRedisState = func(ctx context.Context, sf *streamFlags, redisURL, key string, stderr io.Writer) (stream.MetadataStore, func() error, error) {
	client, err := redisstate.NewRedisClientWithOptions(redisURL, redisClientOptions(sf))
	if err != nil {
		return nil, nil, err
	}
	store, err := redisstate.NewRedisMetadataStore(client, key)
	if err != nil {
		return nil, nil, errors.Join(err, client.Close())
	}
	return store, client.Close, nil
}

// openCursorState prepares the cursor metadata file, if one was requested,
// and resolves the position a resumed run starts from.
//
// It returns nil when no --state-file was given, which every caller reads as
// "no metadata and no pruning".
//
// The file is encrypted when a key was configured: the passphrase or the key
// management service decides how the checkpoints are sealed, and the key
// itself never reaches the disk.
// stateNetworkPassphrase returns the passphrase identity bound into encrypted
// state entries. An empty network keeps the legacy library default (empty
// identity), which existing tests and library callers rely on.
func stateNetworkPassphrase(network string) string {
	if network == "" {
		return ""
	}
	if pass, err := rpc.ExpectedPassphrase(network); err == nil {
		return pass
	}
	return network
}

func openCursorState(ctx context.Context, sf *streamFlags, key, network string, stderr io.Writer) (*cursorState, error) {
	if sf.stateRedisURL == "" && len(sf.stateRedisSentinels) == 0 && (sf.stateFile == "" || !isJournalState(sf)) {
		return nil, nil
	}

	if sf.state.streamID != "" {
		// An explicit --stream-id names the stream in the journal too, so
		// processes sharing one journal keep their checkpoints apart.
		key = sf.state.streamID
	}

	var store stream.MetadataStore
	var closeStore func() error
	if sf.stateRedisURL != "" || len(sf.stateRedisSentinels) > 0 {
		redisKey := sf.stateRedisKey
		if redisKey == "" {
			redisKey = "prism:cursor:" + key
		}
		st, closer, err := openRedisState(ctx, sf, sf.stateRedisURL, redisKey, stderr)
		if err != nil {
			return nil, err
		}
		store = st
		closeStore = closer
	} else {
		source, err := stateKeySource(sf)
		if err != nil {
			return nil, err
		}
		if source != nil {
			encrypted, err := stream.NewEncryptedStateStoreWithOptions(sf.stateFile, source, stream.EncryptedStateOptions{
				NetworkPassphrase: stateNetworkPassphrase(network),
				AllowRewind:       sf.stateAllowRewind,
			})
			if err != nil {
				return nil, err
			}
			store = encrypted
		} else {
			plain, err := stream.NewSharedFileMetadataStore(sf.stateFile)
			if err != nil {
				return nil, err
			}
			store = plain
		}
	}
	state := &cursorState{store: store, key: key, closeStore: closeStore}

	if sf.resume {
		meta, found, err := store.Latest(ctx, key)
		if err != nil {
			return nil, err
		}
		if found && meta.Cursor != "" {
			state.cursor = meta.Cursor
			fmt.Fprintf(stderr, "prism: resuming %s from the cursor recorded at ledger %d\n",
				key, meta.Ledger)
		}
	}

	pruner, err := stream.NewPruner(store, stream.PruneOptions{
		Interval: sf.pruneInterval,
		Keep:     sf.pruneKeep,
		MaxAge:   sf.pruneMaxAge,
		OnPrune: func(stats stream.PruneStats) {
			if stats.Removed == 0 {
				return
			}
			fmt.Fprintf(stderr, "prism: pruned %d cursor metadata entries, %d kept\n",
				stats.Removed, stats.Kept)
		},
		OnError: func(err error) {
			fmt.Fprintf(stderr, "prism: pruning cursor metadata: %v\n", err)
		},
	})
	if err != nil {
		return nil, err
	}
	state.pruner = pruner
	if err := pruner.Start(ctx); err != nil {
		return nil, err
	}
	return state, nil
}

// record appends a checkpoint for the position the stream just reached.
//
// A failure here is reported rather than fatal: the stream is still
// delivering records, and a journal that lags behind only means a later run
// resumes a little further back than it could have.
//
// The context is stripped of its cancellation, because the most important
// checkpoint of all is the last one: it is written while the process is
// shutting down, and a checkpoint that is dropped there is exactly the one
// the next run needs.
func (s *cursorState) record(ctx context.Context, page stream.Page) error {
	if s == nil || s.store == nil {
		return nil
	}
	if page.Cursor == "" {
		// The source offered no position, so there is nothing to resume
		// from. Recording an empty cursor would only push a usable
		// checkpoint out of reach.
		return nil
	}
	return s.store.Append(context.WithoutCancel(ctx), stream.CursorMetadata{
		Key:        s.key,
		Cursor:     page.Cursor,
		Ledger:     page.Ledger,
		RecordedAt: time.Now().UTC(),
	})
}

// close stops the background pruner and compacts the file one last time, so
// a short run does not leave a journal behind for the next one to inherit.
func (s *cursorState) close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	var errs []error
	if s.closeStore != nil {
		if err := s.closeStore(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.pruner != nil {
		if err := s.pruner.Close(); err != nil {
			errs = append(errs, err)
		}
		if _, err := s.pruner.PruneOnce(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
