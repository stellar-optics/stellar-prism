// Package state provides Redis-backed implementations of the stream.MetadataStore,
// stream.StateStore, stream.CursorStore, and distributed lease interfaces.
//
// All types are safe for concurrent use.  A minimal RESP/TCP client is bundled
// so that the package has no external Redis driver dependency; callers that
// already use a full driver (e.g. github.com/redis/go-redis) can supply their
// own client via the [RedisClient] interface.
package state

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// RedisClient is the small surface the Redis-backed state stores need.
//
// It is intentionally tiny so that tests can substitute a mock without
// pulling in a real Redis driver, and so that the production implementation
// can be backed by a minimal RESP client.
type RedisClient interface {
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key string, value any, expiration time.Duration) error
	SetNX(ctx context.Context, key string, value any, expiration time.Duration) (bool, error)
	Eval(ctx context.Context, script string, keys []string, args ...any) (any, error)
	Del(ctx context.Context, key string) error
	Close() error
}

// RedisPipelineClient executes multiple RESP commands in a single pipelined
// round trip. The bundled RESP client implements this interface.
type RedisPipelineClient interface {
	Pipeline(ctx context.Context, cmds [][]string) ([]any, error)
	Close() error
}

// ErrRedisNil reports that a key does not exist in Redis.
var ErrRedisNil = errors.New("redis: nil")

var errType = reflect.TypeOf((*error)(nil)).Elem()

// ---------------------------------------------------------------------------
// reflection helpers
// ---------------------------------------------------------------------------

func invokeMethod(client any, name string, args []any) (any, bool, error) {
	if client == nil {
		return nil, false, errors.New("redis client is nil")
	}
	v := reflect.ValueOf(client)
	method := v.MethodByName(name)
	if !method.IsValid() {
		return nil, false, nil
	}
	mt := method.Type()
	n := mt.NumIn()
	variadic := mt.IsVariadic()
	minArgs := n
	if variadic {
		minArgs = n - 1
	}
	if len(args) < minArgs {
		return nil, false, nil
	}
	if !variadic && len(args) != n {
		return nil, false, nil
	}

	in := make([]reflect.Value, 0, n)
	if variadic {
		for i := 0; i < n-1; i++ {
			rv := reflect.ValueOf(args[i])
			pt := mt.In(i)
			if !rv.Type().AssignableTo(pt) {
				if rv.Type().ConvertibleTo(pt) {
					rv = rv.Convert(pt)
				} else {
					return nil, false, nil
				}
			}
			in = append(in, rv)
		}
		sliceType := mt.In(n - 1)
		elemType := sliceType.Elem()
		restCount := len(args) - (n - 1)
		slice := reflect.MakeSlice(sliceType, restCount, restCount)
		for j := 0; j < restCount; j++ {
			rv := reflect.ValueOf(args[n-1+j])
			if !rv.Type().AssignableTo(elemType) {
				if rv.Type().ConvertibleTo(elemType) {
					rv = rv.Convert(elemType)
				} else {
					return nil, false, nil
				}
			}
			slice.Index(j).Set(rv)
		}
		in = append(in, slice)
	} else {
		for i, arg := range args {
			rv := reflect.ValueOf(arg)
			pt := mt.In(i)
			if !rv.Type().AssignableTo(pt) {
				if rv.Type().ConvertibleTo(pt) {
					rv = rv.Convert(pt)
				} else {
					return nil, false, nil
				}
			}
			in = append(in, rv)
		}
	}

	outs := method.Call(in)
	var res any
	var err error
	if mt.NumOut() > 0 {
		lastIdx := mt.NumOut() - 1
		if mt.Out(lastIdx).Implements(errType) {
			if !outs[lastIdx].IsNil() {
				if e, ok := outs[lastIdx].Interface().(error); ok {
					err = e
				}
			}
			if mt.NumOut() > 1 {
				res = outs[0].Interface()
			}
		} else {
			res = outs[0].Interface()
		}
	}
	return res, true, err
}

func callAny(client any, names []string, argSets [][]any) (any, bool, error) {
	for _, name := range names {
		for _, args := range argSets {
			if res, ok, err := invokeMethod(client, name, args); ok {
				return res, true, err
			}
		}
	}
	return nil, false, nil
}

func isNilReply(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "nil") || strings.Contains(s, "not found") || strings.Contains(s, "no such")
}

func asString(v any) (string, error) {
	switch x := v.(type) {
	case nil:
		return "", nil
	case string:
		return x, nil
	case []byte:
		return string(x), nil
	case bool:
		if x {
			return "1", nil
		}
		return "0", nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return fmt.Sprintf("%v", x), nil
	}
	rv := reflect.ValueOf(v)
	if rv.IsValid() {
		for _, name := range []string{"String", "Val", "Text", "Bytes"} {
			m := rv.MethodByName(name)
			if m.IsValid() {
				mt := m.Type()
				if mt.NumIn() == 0 && mt.NumOut() >= 1 {
					outs := m.Call(nil)
					if mt.NumOut() == 1 {
						if s, ok := outs[0].Interface().(string); ok {
							return s, nil
						}
						if b, ok := outs[0].Interface().([]byte); ok {
							return string(b), nil
						}
					}
					if mt.NumOut() == 2 {
						if e, ok := outs[1].Interface().(error); ok && e != nil {
							return "", e
						}
						if s, ok := outs[0].Interface().(string); ok {
							return s, nil
						}
					}
				}
			}
		}
	}
	return "", fmt.Errorf("cannot convert %T to string", v)
}

func parseRedisKey(key any, fallback string) (string, error) {
	switch v := key.(type) {
	case nil:
		if fallback != "" {
			return fallback, nil
		}
		return "", errors.New("redis key is required")
	case string:
		if v == "" {
			if fallback != "" {
				return fallback, nil
			}
			return "", errors.New("redis key is required")
		}
		return v, nil
	case fmt.Stringer:
		return v.String(), nil
	}
	rv := reflect.ValueOf(key)
	if rv.IsValid() {
		for _, field := range []string{"Key", "RedisKey", "StateRedisKey", "Name", "stateRedisKey"} {
			f := rv.FieldByName(field)
			if f.IsValid() && f.Kind() == reflect.String && f.String() != "" {
				return f.String(), nil
			}
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", errors.New("redis key is required")
}

// ---------------------------------------------------------------------------
// generic client calls
// ---------------------------------------------------------------------------

type redisStoreBase struct {
	client any
	key    string
	mu     sync.Mutex
}

func (b *redisStoreBase) get(ctx context.Context, key string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	argSets := [][]any{{ctx, key}, {key}}
	res, ok, err := callAny(b.client, []string{"Get", "GetCtx", "Do"}, argSets)
	if !ok {
		return "", errors.New("redis client has no Get method")
	}
	if err != nil {
		if isNilReply(err) {
			return "", nil
		}
		return "", err
	}
	if res == nil {
		return "", nil
	}
	return asString(res)
}

func (b *redisStoreBase) set(ctx context.Context, key string, value any, expiration time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	argSets := [][]any{
		{ctx, key, value, expiration},
		{ctx, key, value},
		{key, value, expiration},
		{key, value},
	}
	_, ok, err := callAny(b.client, []string{"Set", "SetEx", "SetNX"}, argSets)
	if !ok {
		return errors.New("redis client has no Set method")
	}
	return err
}

func (b *redisStoreBase) setNX(ctx context.Context, key string, value any, expiration time.Duration) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	argSets := [][]any{
		{ctx, key, value, expiration},
		{ctx, key, value},
		{key, value, expiration},
		{key, value},
	}
	res, ok, err := callAny(b.client, []string{"SetNX", "Set"}, argSets)
	if !ok {
		return false, errors.New("redis client has no SetNX method")
	}
	if err != nil {
		return false, err
	}
	if res == nil {
		return true, nil
	}
	switch x := res.(type) {
	case bool:
		return x, nil
	case int, int8, int16, int32, int64:
		return reflect.ValueOf(x).Int() != 0, nil
	case string:
		return x == "OK" || x == "1", nil
	}
	rv := reflect.ValueOf(res)
	if rv.IsValid() {
		m := rv.MethodByName("Val")
		if m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() >= 1 {
			outs := m.Call(nil)
			if b, ok := outs[0].Interface().(bool); ok {
				return b, nil
			}
		}
		m = rv.MethodByName("Result")
		if m.IsValid() && m.Type().NumIn() == 0 && m.Type().NumOut() >= 1 {
			outs := m.Call(nil)
			if b, ok := outs[0].Interface().(bool); ok {
				return b, nil
			}
		}
	}
	// If Set was used as fallback, assume success.
	return true, nil
}

func (b *redisStoreBase) del(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	argSets := [][]any{{ctx, key}, {key}}
	_, ok, err := callAny(b.client, []string{"Del", "Delete", "Unlink"}, argSets)
	if !ok {
		return nil
	}
	return err
}

// ---------------------------------------------------------------------------
// RedisMetadataStore (stream.MetadataStore)
// ---------------------------------------------------------------------------

// RedisMetadataStore is a [stream.MetadataStore] backed by a single Redis key.
// Checkpoint entries are stored as a JSON array; use Prune to bound its size.
type RedisMetadataStore struct {
	redisStoreBase
}

// NewRedisMetadataStore returns a [RedisMetadataStore] that stores entries
// under key in the given Redis client.
func NewRedisMetadataStore(client any, key any) (*RedisMetadataStore, error) {
	k, err := parseRedisKey(key, "")
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is required")
	}
	return &RedisMetadataStore{redisStoreBase: redisStoreBase{client: client, key: k}}, nil
}

// NewRedisStore is an alias for [NewRedisMetadataStore].
func NewRedisStore(client any, key any) (*RedisMetadataStore, error) {
	return NewRedisMetadataStore(client, key)
}

func (s *RedisMetadataStore) loadEntries(ctx context.Context) ([]stream.CursorMetadata, error) {
	raw, err := s.get(ctx, s.key)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var entries []stream.CursorMetadata
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return nil, fmt.Errorf("decoding redis cursor metadata: %w", err)
	}
	return entries, nil
}

func (s *RedisMetadataStore) saveEntries(ctx context.Context, entries []stream.CursorMetadata) error {
	data, err := json.Marshal(entries)
	if err != nil {
		return fmt.Errorf("encoding redis cursor metadata: %w", err)
	}
	return s.set(ctx, s.key, string(data), 0)
}

// Append adds meta to the checkpoint list stored in Redis.
func (s *RedisMetadataStore) Append(ctx context.Context, meta stream.CursorMetadata) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if meta.RecordedAt.IsZero() {
		meta.RecordedAt = time.Now().UTC()
	}
	entries, err := s.loadEntries(ctx)
	if err != nil {
		return err
	}
	entries = append(entries, meta)
	return s.saveEntries(ctx, entries)
}

// Latest returns the most recent checkpoint for key, or false if none exists.
func (s *RedisMetadataStore) Latest(ctx context.Context, key string) (stream.CursorMetadata, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	entries, err := s.loadEntries(ctx)
	if err != nil {
		return stream.CursorMetadata{}, false, err
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Key == key {
			return entries[i], true, nil
		}
	}
	return stream.CursorMetadata{}, false, nil
}

// Entries returns all stored checkpoints for key.
func (s *RedisMetadataStore) Entries(ctx context.Context, key string) ([]stream.CursorMetadata, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	entries, err := s.loadEntries(ctx)
	if err != nil {
		return nil, err
	}
	var out []stream.CursorMetadata
	for _, e := range entries {
		if e.Key == key {
			out = append(out, e)
		}
	}
	return out, nil
}

// All returns every stored checkpoint, for every key, oldest first. It
// implements stream.JournalStore.
func (s *RedisMetadataStore) All(ctx context.Context) ([]stream.CursorMetadata, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadEntries(ctx)
}

// Replace replaces the whole stored list with entries in one SET, so a
// reader sees either the old list or the new one. It implements
// stream.JournalStore.
func (s *RedisMetadataStore) Replace(ctx context.Context, entries []stream.CursorMetadata) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if entries == nil {
		entries = []stream.CursorMetadata{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveEntries(ctx, entries)
}

var _ stream.JournalStore = (*RedisMetadataStore)(nil)

// Prune removes checkpoints that fall outside policy, compacting the stored list.
func (s *RedisMetadataStore) Prune(ctx context.Context, policy stream.PrunePolicy) (stream.PruneStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := s.loadEntries(ctx)
	if err != nil {
		return stream.PruneStats{}, err
	}

	// Count retained per key, ignoring expired entries.
	counts := make(map[string]int)
	for _, e := range entries {
		if policy.Cutoff.IsZero() || !e.RecordedAt.Before(policy.Cutoff) {
			counts[e.Key]++
		}
	}

	stats := stream.PruneStats{}
	seen := make(map[string]int)
	kept := make([]stream.CursorMetadata, 0, len(entries))
	for _, e := range entries {
		if !policy.Cutoff.IsZero() && e.RecordedAt.Before(policy.Cutoff) {
			stats.Removed++
			continue
		}
		index := seen[e.Key]
		seen[e.Key] = index + 1
		keyCount := counts[e.Key]
		if policy.Keep > 0 && index < keyCount-policy.Keep {
			stats.Removed++
			continue
		}
		kept = append(kept, e)
		stats.Kept++
	}
	if err := s.saveEntries(ctx, kept); err != nil {
		return stream.PruneStats{}, err
	}
	return stats, nil
}

// ---------------------------------------------------------------------------
// RedisStateStore (stream.StateStore)
// ---------------------------------------------------------------------------

// RedisStateStore is a [stream.StateStore] backed by a single Redis key.
type RedisStateStore struct {
	redisStoreBase
	mu sync.Mutex
}

// NewRedisStateStore returns a [RedisStateStore] that persists state
// under key in the given Redis client.
func NewRedisStateStore(client any, key any) (*RedisStateStore, error) {
	k, err := parseRedisKey(key, "")
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is required")
	}
	return &RedisStateStore{redisStoreBase: redisStoreBase{client: client, key: k}}, nil
}

// Load reads the stream state from Redis.
func (s *RedisStateStore) Load() (stream.State, error) {
	ctx := context.Background()
	raw, err := s.get(ctx, s.key)
	if err != nil {
		return stream.State{}, err
	}
	if strings.TrimSpace(raw) == "" {
		return stream.State{}, nil
	}
	var st stream.State
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return stream.State{}, fmt.Errorf("decoding redis stream state: %w", err)
	}
	return st, nil
}

// Save writes st to Redis.
func (s *RedisStateStore) Save(st stream.State) error {
	ctx := context.Background()
	s.mu.Lock()
	defer s.mu.Unlock()
	if st.Source == "" {
		return errors.New("stream state must record which stream it belongs to")
	}
	st.Version = stream.StateVersion
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("encoding redis stream state: %w", err)
	}
	return s.set(ctx, s.key, string(data), 0)
}

// LoadContext is like [RedisStateStore.Load] but accepts a context.
func (s *RedisStateStore) LoadContext(ctx context.Context) (stream.State, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_ = ctx
	return s.Load()
}

// SaveContext is like [RedisStateStore.Save] but accepts a context.
func (s *RedisStateStore) SaveContext(ctx context.Context, st stream.State) error {
	if ctx == nil {
		ctx = context.Background()
	}
	_ = ctx
	return s.Save(st)
}

// ---------------------------------------------------------------------------
// RedisCursorStore (stream.CursorStore)
// ---------------------------------------------------------------------------

// RedisCursorStore is a [stream.CursorStore] backed by Redis.
// Each cursor is stored under its own key.
type RedisCursorStore struct {
	redisStoreBase
	mu sync.Mutex
}

// NewRedisCursorStore returns a [RedisCursorStore] using client, with
// key as the default Redis key when a per-cursor key is not supplied.
func NewRedisCursorStore(client any, key any) (*RedisCursorStore, error) {
	k, err := parseRedisKey(key, "")
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is required")
	}
	return &RedisCursorStore{redisStoreBase: redisStoreBase{client: client, key: k}}, nil
}

// NewRedisCursor is an alias for [NewRedisCursorStore].
func NewRedisCursor(client any, key any) (*RedisCursorStore, error) {
	return NewRedisCursorStore(client, key)
}

func (s *RedisCursorStore) redisKeyFor(key string) string {
	if key != "" {
		return key
	}
	return s.key
}

// Load reads the cursor state for key from Redis.
func (s *RedisCursorStore) Load(ctx context.Context, key string) (stream.CursorState, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rk := s.redisKeyFor(key)
	raw, err := s.get(ctx, rk)
	if err != nil {
		return stream.CursorState{}, err
	}
	if strings.TrimSpace(raw) == "" {
		return stream.CursorState{}, fmt.Errorf("cursor %q: %w", key, stream.ErrNoCursor)
	}
	var st stream.CursorState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return stream.CursorState{}, fmt.Errorf("loading cursor %q: %w", key, err)
	}
	return st, nil
}

// Save persists state for key to Redis.
func (s *RedisCursorStore) Save(ctx context.Context, key string, state stream.CursorState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if key == "" {
		return errors.New("cursor key must not be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rk := s.redisKeyFor(key)
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encoding cursor %q: %w", key, err)
	}
	return s.set(ctx, rk, string(data), 0)
}

// ---------------------------------------------------------------------------
// Redis lease (distributed leader)
// ---------------------------------------------------------------------------

// RedisLease implements a distributed leader election using Redis SET NX.
// The holder acquires the lease with [RedisLease.Acquire] and must call
// [RedisLease.Renew] at least every TTL/2 to keep it.
type RedisLease struct {
	redisStoreBase
	holder string
	ttl    time.Duration
}

// NewRedisLease creates a [RedisLease] with the default 15-second TTL.
func NewRedisLease(client any, key any) (*RedisLease, error) {
	return NewRedisLeaseWithTTL(client, key, 15*time.Second, "")
}

// NewRedisLeaseWithTTL creates a [RedisLease] with a custom TTL and holder name.
func NewRedisLeaseWithTTL(client any, key any, ttl time.Duration, holder string) (*RedisLease, error) {
	k, err := parseRedisKey(key, "")
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is required")
	}
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	if holder == "" {
		holder = "prism"
	}
	return &RedisLease{
		redisStoreBase: redisStoreBase{client: client, key: k},
		holder:         holder,
		ttl:            ttl,
	}, nil
}

// NewRedisLeaderLease is an alias for [NewRedisLease].
func NewRedisLeaderLease(client any, key any) (*RedisLease, error) {
	return NewRedisLease(client, key)
}

// NewLeaderLease is an alias for [NewRedisLease].
func NewLeaderLease(client any, key any) (*RedisLease, error) {
	return NewRedisLease(client, key)
}

// Key returns the Redis key the lease is stored under.
func (l *RedisLease) Key() string { return l.key }

// Holder returns the value written to the lease key to identify this instance.
func (l *RedisLease) Holder() string { return l.holder }

// TTL returns the lease's time-to-live.
func (l *RedisLease) TTL() time.Duration { return l.ttl }

// Acquire attempts to take the lease using SET NX.
// It returns true when the lease was granted.
func (l *RedisLease) Acquire(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return l.setNX(ctx, l.key, l.holder, l.ttl)
}

// Renew refreshes the lease TTL.  It returns true when the renewal succeeded.
func (l *RedisLease) Renew(ctx context.Context) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := l.set(ctx, l.key, l.holder, l.ttl); err != nil {
		return false, err
	}
	return true, nil
}

// Release deletes the lease key, yielding it to the next candidate.
func (l *RedisLease) Release(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return l.del(ctx, l.key)
}

// TryAcquire is an alias for [RedisLease.Acquire].
func (l *RedisLease) TryAcquire(ctx context.Context) (bool, error) {
	return l.Acquire(ctx)
}

// Backend adapts this RedisLease to the [stream.LeaseBackend] interface with
// monotonic epoch fencing.
func (l *RedisLease) Backend(clock stream.Clock) *RedisLeaseBackend {
	if clock == nil {
		clock = stream.RealClock{}
	}
	return &RedisLeaseBackend{
		redisStoreBase: redisStoreBase{client: l.client, key: l.key},
		clock:          clock,
	}
}

// RedisLeaseBackend implements [stream.LeaseBackend] using Redis SET NX and a
// separate monotonic epoch key (<key>:epoch) so fencing tokens never decrease
// across handovers or key expirations.
type RedisLeaseBackend struct {
	redisStoreBase
	clock stream.Clock
}

// NewRedisLeaseBackend creates a Redis-backed [stream.LeaseBackend] stored
// under key.
func NewRedisLeaseBackend(client any, key any, clock stream.Clock) (*RedisLeaseBackend, error) {
	k, err := parseRedisKey(key, "")
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("redis client is required")
	}
	if clock == nil {
		clock = stream.RealClock{}
	}
	return &RedisLeaseBackend{
		redisStoreBase: redisStoreBase{client: client, key: k},
		clock:          clock,
	}, nil
}

func (b *RedisLeaseBackend) epochKey() string { return b.key + ":epoch" }

// Acquire claims the lease via SET NX when absent or expired, advancing the
// monotonic epoch counter.
func (b *RedisLeaseBackend) Acquire(ctx context.Context, holder string, ttl time.Duration) (stream.LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()

	raw, err := b.get(ctx, b.key)
	if err != nil {
		return stream.LeaseRecord{}, false, err
	}
	if strings.TrimSpace(raw) != "" {
		var current stream.LeaseRecord
		if err := json.Unmarshal([]byte(raw), &current); err == nil && current.Holder != "" && !current.Expired(now) {
			return stream.LeaseRecord{}, false, nil
		}
		// Expired or unreadable record still present in Redis; clear it before SET NX.
		if err := b.del(ctx, b.key); err != nil {
			return stream.LeaseRecord{}, false, err
		}
	}

	claim := stream.LeaseRecord{
		Holder:     holder,
		AcquiredAt: now,
		RenewedAt:  now,
		ExpiresAt:  now.Add(ttl),
	}
	claimBytes, err := json.Marshal(claim)
	if err != nil {
		return stream.LeaseRecord{}, false, fmt.Errorf("encoding redis lease claim: %w", err)
	}
	ok, err := b.setNX(ctx, b.key, string(claimBytes), ttl)
	if err != nil || !ok {
		return stream.LeaseRecord{}, false, err
	}

	var prevEpoch uint64
	if rawEpoch, err := b.get(ctx, b.epochKey()); err == nil && strings.TrimSpace(rawEpoch) != "" {
		if parsed, parseErr := strconv.ParseUint(strings.TrimSpace(rawEpoch), 10, 64); parseErr == nil {
			prevEpoch = parsed
		}
	} else if err != nil {
		_ = b.del(ctx, b.key)
		return stream.LeaseRecord{}, false, err
	}

	nextEpoch := prevEpoch + 1
	if err := b.set(ctx, b.epochKey(), strconv.FormatUint(nextEpoch, 10), 0); err != nil {
		_ = b.del(ctx, b.key)
		return stream.LeaseRecord{}, false, err
	}

	claim.Epoch = nextEpoch
	finalBytes, err := json.Marshal(claim)
	if err != nil {
		_ = b.del(ctx, b.key)
		return stream.LeaseRecord{}, false, fmt.Errorf("encoding redis lease record: %w", err)
	}
	if err := b.set(ctx, b.key, string(finalBytes), ttl); err != nil {
		return stream.LeaseRecord{}, false, err
	}
	return claim, true, nil
}

// Renew extends the lease TTL when holder and epoch still match an unexpired
// record.
func (b *RedisLeaseBackend) Renew(ctx context.Context, holder string, epoch uint64, ttl time.Duration) (stream.LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()

	raw, err := b.get(ctx, b.key)
	if err != nil {
		return stream.LeaseRecord{}, false, err
	}
	if strings.TrimSpace(raw) == "" {
		return stream.LeaseRecord{}, false, nil
	}
	var current stream.LeaseRecord
	if err := json.Unmarshal([]byte(raw), &current); err != nil {
		return stream.LeaseRecord{}, false, nil //nolint:nilerr // unreadable lease treated as lost
	}
	if current.Holder != holder || current.Epoch != epoch || current.Expired(now) {
		return stream.LeaseRecord{}, false, nil
	}

	current.RenewedAt = now
	current.ExpiresAt = now.Add(ttl)
	data, err := json.Marshal(current)
	if err != nil {
		return stream.LeaseRecord{}, false, fmt.Errorf("encoding redis lease renewal: %w", err)
	}
	if err := b.set(ctx, b.key, string(data), ttl); err != nil {
		return stream.LeaseRecord{}, false, err
	}
	return current, true, nil
}

// Release deletes the lease key if it is still owned by holder at epoch,
// leaving the monotonic epoch key intact.
func (b *RedisLeaseBackend) Release(ctx context.Context, holder string, epoch uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := b.get(ctx, b.key)
	if err != nil || strings.TrimSpace(raw) == "" {
		return err
	}
	var current stream.LeaseRecord
	if err := json.Unmarshal([]byte(raw), &current); err != nil {
		return nil //nolint:nilerr // unreadable lease cannot match holder
	}
	if current.Holder == holder && current.Epoch == epoch {
		return b.del(ctx, b.key)
	}
	return nil
}

// Read returns the current lease record stored in Redis.
func (b *RedisLeaseBackend) Read(ctx context.Context) (stream.LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := b.get(ctx, b.key)
	if err != nil {
		return stream.LeaseRecord{}, false, err
	}
	if strings.TrimSpace(raw) == "" {
		return stream.LeaseRecord{}, false, nil
	}
	var current stream.LeaseRecord
	if err := json.Unmarshal([]byte(raw), &current); err != nil {
		return stream.LeaseRecord{}, false, nil //nolint:nilerr // unreadable lease treated as absent
	}
	if current.Holder == "" {
		return stream.LeaseRecord{}, false, nil
	}
	return current, true, nil
}

// ---------------------------------------------------------------------------
// Minimal TCP Redis client (RESP)
// ---------------------------------------------------------------------------

type redisTCPClient struct {
	address   string
	password  string
	username  string
	db        int
	tls       bool
	tlsConfig *tls.Config
	timeout   time.Duration
}

// NewRedisClient parses rawURL (redis:// or rediss://) and returns a minimal
// Redis client that speaks the RESP protocol. For rediss://, the connection
// is established over TLS with SNI support. The username from the URL is
// included in the AUTH command (Redis 6+ ACL support).
//
// Returns an error if the database path (after / in the URL) is not a valid
// integer, so operators are informed of typos like --redis-url "/l" which would
// otherwise silently write cursors to DB 0.
// NewRedisClient parses rawURL and returns a RESP client.
func NewRedisClient(rawURL string) (RedisClient, error) {
	return NewRedisClientWithTLS(rawURL, nil)
}

// NewRedisClientWithTLS parses rawURL and returns a RESP client using tlsCfg
// when the URL scheme is rediss:// (or when tlsCfg is non-nil).
func NewRedisClientWithTLS(rawURL string, tlsCfg *tls.Config) (RedisClient, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis url: %w", err)
	}
	if u.Scheme != "redis" && u.Scheme != "rediss" {
		return nil, fmt.Errorf("redis url must use redis:// or rediss://")
	}
	host := u.Host
	if host == "" {
		host = "localhost:6379"
	}
	// Parse the database number from the path (e.g. /9 for DB 9).
	// Return an error if the path is not a valid integer, so operators are
	// informed of typos like /l which would silently write to DB 0.
	db := 0
	if u.Path != "" && u.Path != "/" {
		n, err := strconv.Atoi(strings.TrimPrefix(u.Path, "/"))
		if err != nil {
			return nil, fmt.Errorf(
				"redis url database path %q is not a valid integer: %w",
				u.Path, err)
		}
		db = n
	}
	password := ""
	var username string
	if u.User != nil {
		password, _ = u.User.Password()
		username = u.User.Username()
	}
	return &redisTCPClient{
		address:   host,
		password:  password,
		username:  username,
		db:        db,
		tls:       u.Scheme == "rediss" || tlsCfg != nil,
		tlsConfig: tlsCfg,
		timeout:   5 * time.Second,
	}, nil
}

func (c *redisTCPClient) dial() (net.Conn, error) {
	var conn net.Conn
	var err error

	if c.tls {
		// For rediss://, establish a TLS connection with SNI.
		rawConn, err := net.DialTimeout("tcp", c.address, c.timeout)
		if err != nil {
			return nil, err
		}
		if err := rawConn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
			return nil, errors.Join(err, rawConn.Close())
		}
		// Configure TLS with SNI set to the host and minimum TLS version 1.2.
		var tlsConfig *tls.Config
		if c.tlsConfig != nil {
			tlsConfig = c.tlsConfig.Clone()
		} else {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if tlsConfig.ServerName == "" {
			host, _, splitErr := net.SplitHostPort(c.address)
			if splitErr == nil && host != "" {
				tlsConfig.ServerName = host
			} else {
				tlsConfig.ServerName = c.address
			}
		}
		if tlsConfig.MinVersion == 0 {
			tlsConfig.MinVersion = tls.VersionTLS12
		}
		conn = tls.Client(rawConn, tlsConfig)
	} else {
		conn, err = net.DialTimeout("tcp", c.address, c.timeout)
		if err != nil {
			return nil, err
		}
		if err := conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
	}

	// AUTH: send AUTH <username> <password> when a username is present,
	// otherwise just AUTH <password>. Redis 6+ ACL usernames require the
	// two-argument form; without a username Redis authenticates as default
	// and fails with WRONGPASS.
	if c.password != "" {
		if c.username != "" {
			if _, err := c.doConn(conn, "AUTH", c.username, c.password); err != nil {
				return nil, errors.Join(err, conn.Close())
			}
		} else {
			if _, err := c.doConn(conn, "AUTH", c.password); err != nil {
				return nil, errors.Join(err, conn.Close())
			}
		}
	}
	if c.db != 0 {
		if _, err := c.doConn(conn, "SELECT", strconv.Itoa(c.db)); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
	}
	return conn, nil
}

func (c *redisTCPClient) do(ctx context.Context, args ...string) (res any, err error) {
	conn, err := c.dial()
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	if ctx != nil {
		if d, ok := ctx.Deadline(); ok {
			if err := conn.SetDeadline(d); err != nil {
				return nil, err
			}
		}
	}
	return c.doConn(conn, args...)
}

func (c *redisTCPClient) doConn(conn net.Conn, args ...string) (any, error) {
	if _, err := conn.Write(encodeRESPCommand(args...)); err != nil {
		return nil, err
	}
	return readRESP(conn)
}

func encodeRESPCommand(args ...string) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return []byte(b.String())
}

// Pipeline executes cmds in a single TCP/TLS round trip and returns one result
// per command (or an error per command if a command returned a RESP error).
func (c *redisTCPClient) Pipeline(ctx context.Context, cmds [][]string) ([]any, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	conn, err := c.dial()
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := conn.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	if ctx != nil {
		if d, ok := ctx.Deadline(); ok {
			if err := conn.SetDeadline(d); err != nil {
				return nil, err
			}
		}
	}
	var buf strings.Builder
	for _, cmd := range cmds {
		buf.Write(encodeRESPCommand(cmd...))
	}
	if _, err := conn.Write([]byte(buf.String())); err != nil {
		return nil, err
	}
	results := make([]any, len(cmds))
	for i := range cmds {
		res, rerr := readRESP(conn)
		if rerr != nil {
			results[i] = rerr
		} else {
			results[i] = res
		}
	}
	return results, nil
}

func readRESP(conn net.Conn) (any, error) {
	buf := make([]byte, 1)
	// read first byte
	if _, err := conn.Read(buf); err != nil {
		return nil, err
	}
	switch buf[0] {
	case '+':
		line, err := readLine(conn)
		if err != nil {
			return nil, err
		}
		return line, nil
	case '-':
		line, err := readLine(conn)
		if err != nil {
			return nil, err
		}
		return nil, errors.New(line)
	case ':':
		line, err := readLine(conn)
		if err != nil {
			return nil, err
		}
		n, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP integer %q: %w", line, err)
		}
		return n, nil
	case '$':
		line, err := readLine(conn)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP bulk length %q: %w", line, err)
		}
		if n < 0 {
			return nil, nil
		}
		data := make([]byte, n)
		if _, err := readFull(conn, data); err != nil {
			return nil, err
		}
		// consume trailing \r\n
		if _, err := readLine(conn); err != nil {
			return nil, err
		}
		return string(data), nil
	case '*':
		line, err := readLine(conn)
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP array length %q: %w", line, err)
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, 0, n)
		for i := 0; i < n; i++ {
			v, err := readRESP(conn)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown RESP type %q", buf[0])
	}
}

func readLine(conn net.Conn) (string, error) {
	var b []byte
	buf := make([]byte, 1)
	for {
		_, err := conn.Read(buf)
		if err != nil {
			return string(b), err
		}
		b = append(b, buf[0])
		if len(b) >= 2 && b[len(b)-2] == '\r' && b[len(b)-1] == '\n' {
			return string(b[:len(b)-2]), nil
		}
	}
}

func readFull(conn net.Conn, data []byte) (int, error) {
	total := 0
	for total < len(data) {
		n, err := conn.Read(data[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// RedisClient methods for tcp client.
func (c *redisTCPClient) Get(ctx context.Context, key string) (string, error) {
	v, err := c.do(ctx, "GET", key)
	if err != nil {
		return "", err
	}
	if v == nil {
		return "", ErrRedisNil
	}
	s, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("unexpected GET reply %T", v)
	}
	return s, nil
}

func (c *redisTCPClient) Set(ctx context.Context, key string, value any, expiration time.Duration) error {
	args := []string{"SET", key, fmt.Sprintf("%v", value)}
	if expiration > 0 {
		args = append(args, "EX", strconv.FormatInt(int64(expiration.Seconds()), 10))
	}
	_, err := c.do(ctx, args...)
	return err
}

func (c *redisTCPClient) SetNX(ctx context.Context, key string, value any, expiration time.Duration) (bool, error) {
	args := []string{"SET", key, fmt.Sprintf("%v", value), "NX"}
	if expiration > 0 {
		args = append(args, "EX", strconv.FormatInt(int64(expiration.Seconds()), 10))
	}
	v, err := c.do(ctx, args...)
	if err != nil {
		return false, err
	}
	if v == nil {
		return false, nil
	}
	s, ok := v.(string)
	return ok && s == "OK", nil
}

func (c *redisTCPClient) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	cmdArgs := []string{"EVAL", script, strconv.Itoa(len(keys))}
	cmdArgs = append(cmdArgs, keys...)
	for _, a := range args {
		cmdArgs = append(cmdArgs, fmt.Sprintf("%v", a))
	}
	return c.do(ctx, cmdArgs...)
}

func (c *redisTCPClient) Del(ctx context.Context, key string) error {
	_, err := c.do(ctx, "DEL", key)
	return err
}

func (c *redisTCPClient) Close() error { return nil }

// ---------------------------------------------------------------------------
// Compatibility aliases
// ---------------------------------------------------------------------------

// RedisJournalStore is an alias for [RedisMetadataStore].
type RedisJournalStore = RedisMetadataStore

// RedisCheckpointStore is an alias for [RedisMetadataStore].
type RedisCheckpointStore = RedisMetadataStore

// RedisState is an alias for [RedisStateStore].
type RedisState = RedisStateStore

// RedisCursor is an alias for [RedisCursorStore].
type RedisCursor = RedisCursorStore

// RedisLeaderLease is an alias for [RedisLease].
type RedisLeaderLease = RedisLease

// RedisLeader is an alias for [RedisLease].
type RedisLeader = RedisLease

// NewRedisJournalStore is an alias for [NewRedisMetadataStore].
func NewRedisJournalStore(client any, key any) (*RedisMetadataStore, error) {
	return NewRedisMetadataStore(client, key)
}

// NewRedisCheckpointStore is an alias for [NewRedisMetadataStore].
func NewRedisCheckpointStore(client any, key any) (*RedisMetadataStore, error) {
	return NewRedisMetadataStore(client, key)
}

// NewRedisMetadata is an alias for [NewRedisMetadataStore].
func NewRedisMetadata(client any, key any) (*RedisMetadataStore, error) {
	return NewRedisMetadataStore(client, key)
}

// NewStateRedisStore is an alias for [NewRedisStateStore].
func NewStateRedisStore(client any, key any) (*RedisStateStore, error) {
	return NewRedisStateStore(client, key)
}

// NewRedisState is an alias for [NewRedisStateStore].
func NewRedisState(client any, key any) (*RedisStateStore, error) {
	return NewRedisStateStore(client, key)
}

// NewRedisCursorCheckpointStore is an alias for [NewRedisCursorStore].
func NewRedisCursorCheckpointStore(client any, key any) (*RedisCursorStore, error) {
	return NewRedisCursorStore(client, key)
}

// NewRedisCursorStateStore is an alias for [NewRedisCursorStore].
func NewRedisCursorStateStore(client any, key any) (*RedisCursorStore, error) {
	return NewRedisCursorStore(client, key)
}

// NewRedisLeaseStore is an alias for [NewRedisLease].
func NewRedisLeaseStore(client any, key any) (*RedisLease, error) {
	return NewRedisLease(client, key)
}

// OpenRedisClient is an alias for [NewRedisClient].
func OpenRedisClient(rawURL string) (RedisClient, error) {
	return NewRedisClient(rawURL)
}

// NewRedisClientFromURL is an alias for [NewRedisClient].
func NewRedisClientFromURL(rawURL string) (RedisClient, error) {
	return NewRedisClient(rawURL)
}
