// Package state provides Redis-backed implementations of the stream.MetadataStore,
// stream.StateStore, stream.CursorStore, and distributed lease interfaces.
//
// All types are safe for concurrent use.  A minimal RESP/TCP client is bundled
// so that the package has no external Redis driver dependency; callers that
// already use a full driver (e.g. github.com/redis/go-redis) can supply their
// own client via the [RedisClient] interface.
package state

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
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

// RedisOptions configures TLS (custom CA and mTLS client certificates),
// Sentinel master discovery, and Cluster redirect handling for [NewRedisClientWithOptions].
type RedisOptions struct {
	CAFile             string
	CertFile           string
	KeyFile            string
	SentinelAddrs      []string
	SentinelMasterName string
	SentinelPassword   string
	Cluster            bool
	// Timeout bounds each dial and each Redis command read/write. Zero uses
	// DefaultRedisTimeout.
	Timeout time.Duration
	// PoolSize is the maximum number of idle connections kept for reuse.
	// Zero uses DefaultRedisPoolSize.
	PoolSize int
	// IdleTimeout closes pooled connections idle longer than this.
	// Zero uses DefaultRedisIdleTimeout.
	IdleTimeout time.Duration
}

const (
	// DefaultRedisTimeout is the default I/O deadline for a Redis dial or command.
	DefaultRedisTimeout = 5 * time.Second
	// DefaultRedisPoolSize is the default maximum number of idle connections.
	DefaultRedisPoolSize = 4
	// DefaultRedisIdleTimeout is how long an idle connection is kept.
	DefaultRedisIdleTimeout = 5 * time.Minute
	// DefaultRESPMaxBulkBytes bounds a single bulk-string reply.
	DefaultRESPMaxBulkBytes = 64 << 20
	// DefaultRESPMaxArrayLen bounds the element count of an array reply.
	DefaultRESPMaxArrayLen = 1 << 20
	// DefaultRESPMaxNestingDepth bounds array nesting.
	DefaultRESPMaxNestingDepth = 32
	// DefaultRESPMaxLineBytes bounds a RESP header or simple-string line.
	DefaultRESPMaxLineBytes = 64 << 10

	redisHealthCheckInterval = 30 * time.Second
	redisRESPBufferSize      = 16 << 10
)

// RESPLimits bounds the memory and recursion a RESP reply may use before the
// decoder returns a protocol error.
type RESPLimits struct {
	MaxBulkBytes    int
	MaxArrayLen     int
	MaxNestingDepth int
	MaxLineBytes    int
}

// DefaultRESPLimits returns the parser limits used by the bundled Redis client.
func DefaultRESPLimits() RESPLimits {
	return RESPLimits{
		MaxBulkBytes:    DefaultRESPMaxBulkBytes,
		MaxArrayLen:     DefaultRESPMaxArrayLen,
		MaxNestingDepth: DefaultRESPMaxNestingDepth,
		MaxLineBytes:    DefaultRESPMaxLineBytes,
	}
}

func (l RESPLimits) withDefaults() RESPLimits {
	if l.MaxBulkBytes <= 0 {
		l.MaxBulkBytes = DefaultRESPMaxBulkBytes
	}
	if l.MaxArrayLen <= 0 {
		l.MaxArrayLen = DefaultRESPMaxArrayLen
	}
	if l.MaxNestingDepth <= 0 {
		l.MaxNestingDepth = DefaultRESPMaxNestingDepth
	}
	if l.MaxLineBytes <= 0 {
		l.MaxLineBytes = DefaultRESPMaxLineBytes
	}
	return l
}

// redisServerError is an error reply sent by the server (RESP '-'). The
// connection remains usable after it.
type redisServerError struct {
	msg string
}

func (e *redisServerError) Error() string { return e.msg }

type pooledRedisConn struct {
	rc        *redisConn
	addr      string
	idleSince time.Time
}

type redisTCPClient struct {
	mu                 sync.RWMutex
	address            string
	password           string
	username           string
	db                 int
	tls                bool
	tlsBase            *tls.Config
	sentinelAddrs      []string
	sentinelMasterName string
	sentinelPassword   string
	cluster            bool
	timeout            time.Duration
	poolSize           int
	idleTimeout        time.Duration
	healthCheck        time.Duration
	limits             RESPLimits
	idle               []pooledRedisConn
	closed             bool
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
	return NewRedisClientWithOptions(rawURL, RedisOptions{})
}

// NewRedisClientWithOptions constructs a Redis client with custom TLS,
// Sentinel master discovery, and Cluster MOVED/ASK redirect handling.
func NewRedisClientWithOptions(rawURL string, opts RedisOptions) (RedisClient, error) {
	if (opts.CertFile != "") != (opts.KeyFile != "") {
		return nil, errors.New("both redis cert and key files must be provided for mTLS")
	}
	if len(opts.SentinelAddrs) > 0 && strings.TrimSpace(opts.SentinelMasterName) == "" {
		return nil, errors.New("redis sentinel master name is required when sentinel addresses are configured")
	}
	if strings.TrimSpace(opts.SentinelMasterName) != "" && len(opts.SentinelAddrs) == 0 {
		return nil, errors.New("at least one redis sentinel address is required when sentinel master name is configured")
	}

	var tlsBase *tls.Config
	useTLS := opts.CAFile != "" || opts.CertFile != ""
	if rawURL == "" && len(opts.SentinelAddrs) > 0 {
		if useTLS {
			rawURL = "rediss://localhost:6379/0"
		} else {
			rawURL = "redis://localhost:6379/0"
		}
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis url: %w", err)
	}
	if u.Scheme != "redis" && u.Scheme != "rediss" {
		return nil, fmt.Errorf("redis url must use redis:// or rediss://")
	}
	if u.Scheme == "rediss" {
		useTLS = true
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

	if useTLS {
		tlsBase = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
		if opts.CAFile != "" {
			pemBytes, err := os.ReadFile(opts.CAFile)
			if err != nil {
				return nil, fmt.Errorf("read redis CA file %s: %w", opts.CAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, fmt.Errorf("redis CA file %s contains no valid certificates", opts.CAFile)
			}
			tlsBase.RootCAs = pool
		}
		if opts.CertFile != "" && opts.KeyFile != "" {
			cert, err := tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("load redis client cert/key: %w", err)
			}
			tlsBase.Certificates = []tls.Certificate{cert}
		}
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultRedisTimeout
	}
	poolSize := opts.PoolSize
	if poolSize <= 0 {
		poolSize = DefaultRedisPoolSize
	}
	idleTimeout := opts.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = DefaultRedisIdleTimeout
	}
	c := &redisTCPClient{
		address:            host,
		password:           password,
		username:           username,
		db:                 db,
		tls:                useTLS,
		tlsBase:            tlsBase,
		sentinelAddrs:      append([]string(nil), opts.SentinelAddrs...),
		sentinelMasterName: strings.TrimSpace(opts.SentinelMasterName),
		sentinelPassword:   opts.SentinelPassword,
		cluster:            opts.Cluster,
		timeout:            timeout,
		poolSize:           poolSize,
		idleTimeout:        idleTimeout,
		healthCheck:        redisHealthCheckInterval,
		limits:             DefaultRESPLimits(),
	}
	if c.sentinelMasterName != "" {
		if _, err := c.resolveSentinelMaster(context.Background()); err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *redisTCPClient) tlsConfigFor(addr string) *tls.Config {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	var cfg *tls.Config
	if c.tlsBase != nil {
		cfg = c.tlsBase.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	cfg.ServerName = host
	return cfg
}

// redisConn is a connection with a buffered RESP reader. The reader stays
// with the connection so bytes already buffered survive across commands
// when the connection is reused from the pool.
type redisConn struct {
	net.Conn
	br  *bufio.Reader
	dec *respDecoder
}

func newRedisConn(conn net.Conn, limits RESPLimits) *redisConn {
	br := bufio.NewReaderSize(conn, redisRESPBufferSize)
	return &redisConn{Conn: conn, br: br, dec: newRESPDecoder(br, limits)}
}

// setConnDeadline always applies a deadline: the earlier of the caller's
// context deadline and the client's default I/O timeout.
func (c *redisTCPClient) setConnDeadline(conn net.Conn, ctx context.Context) error {
	d := time.Now().Add(c.timeout)
	if ctx != nil {
		if cd, ok := ctx.Deadline(); ok && cd.Before(d) {
			d = cd
		}
	}
	return conn.SetDeadline(d)
}

func (c *redisTCPClient) dialRaw(addr string) (net.Conn, error) {
	if c.tls {
		rawConn, err := net.DialTimeout("tcp", addr, c.timeout)
		if err != nil {
			return nil, err
		}
		if err := rawConn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
			return nil, errors.Join(err, rawConn.Close())
		}
		tlsConn := tls.Client(rawConn, c.tlsConfigFor(addr))
		if err := tlsConn.Handshake(); err != nil {
			return nil, errors.Join(err, tlsConn.Close())
		}
		return tlsConn, nil
	}
	conn, err := net.DialTimeout("tcp", addr, c.timeout)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	return conn, nil
}

func (c *redisTCPClient) dialAddr(addr string) (*redisConn, error) {
	raw, err := c.dialRaw(addr)
	if err != nil {
		return nil, err
	}
	rc := newRedisConn(raw, c.limits)
	if c.password != "" {
		if c.username != "" {
			if _, err := c.doConn(rc, "AUTH", c.username, c.password); err != nil {
				return nil, errors.Join(err, rc.Close())
			}
		} else {
			if _, err := c.doConn(rc, "AUTH", c.password); err != nil {
				return nil, errors.Join(err, rc.Close())
			}
		}
	}
	if c.db != 0 {
		if _, err := c.doConn(rc, "SELECT", strconv.Itoa(c.db)); err != nil {
			return nil, errors.Join(err, rc.Close())
		}
	}
	return rc, nil
}

func (c *redisTCPClient) resolveSentinelMaster(ctx context.Context) (string, error) {
	var errs []error
	for _, saddr := range c.sentinelAddrs {
		raw, err := c.dialRaw(saddr)
		if err != nil {
			errs = append(errs, fmt.Errorf("sentinel %s: %w", saddr, err))
			continue
		}
		conn := newRedisConn(raw, c.limits)
		if err := c.setConnDeadline(conn.Conn, ctx); err != nil {
			_ = conn.Close()
			errs = append(errs, fmt.Errorf("sentinel %s: %w", saddr, err))
			continue
		}
		if c.sentinelPassword != "" {
			if _, err := c.doConn(conn, "AUTH", c.sentinelPassword); err != nil {
				_ = conn.Close()
				errs = append(errs, fmt.Errorf("sentinel %s auth: %w", saddr, err))
				continue
			}
		}
		res, err := c.doConn(conn, "SENTINEL", "get-master-addr-by-name", c.sentinelMasterName)
		_ = conn.Close()
		if err != nil {
			errs = append(errs, fmt.Errorf("sentinel %s query: %w", saddr, err))
			continue
		}
		arr, ok := res.([]any)
		if !ok || len(arr) != 2 {
			errs = append(errs, fmt.Errorf("sentinel %s returned unexpected master reply %T", saddr, res))
			continue
		}
		host, _ := arr[0].(string)
		port, _ := arr[1].(string)
		if host == "" || port == "" {
			errs = append(errs, fmt.Errorf("sentinel %s returned empty master address", saddr))
			continue
		}
		master := net.JoinHostPort(host, port)
		c.mu.Lock()
		c.address = master
		c.mu.Unlock()
		return master, nil
	}
	return "", fmt.Errorf("redis sentinel discovery failed for %q: %w", c.sentinelMasterName, errors.Join(errs...))
}

func (c *redisTCPClient) currentAddress() string {
	c.mu.RLock()
	addr := c.address
	c.mu.RUnlock()
	return addr
}

// acquireConn returns an idle connection for addr when one is available and
// healthy, otherwise it dials a new one. The bool reports whether the
// connection came from the pool.
func (c *redisTCPClient) acquireConn(ctx context.Context, addr string) (*redisConn, bool, error) {
	for {
		now := time.Now()
		c.mu.Lock()
		var pc *pooledRedisConn
		for len(c.idle) > 0 {
			last := c.idle[len(c.idle)-1]
			c.idle = c.idle[:len(c.idle)-1]
			if last.addr != addr || now.Sub(last.idleSince) > c.idleTimeout {
				_ = last.rc.Close()
				continue
			}
			pc = &last
			break
		}
		c.mu.Unlock()
		if pc == nil {
			rc, err := c.dialAddr(addr)
			if err != nil {
				return nil, false, err
			}
			return rc, false, nil
		}
		if c.healthCheck > 0 && now.Sub(pc.idleSince) > c.healthCheck && !c.pingConn(ctx, pc.rc) {
			_ = pc.rc.Close()
			continue
		}
		return pc.rc, true, nil
	}
}

func (c *redisTCPClient) pingConn(ctx context.Context, rc *redisConn) bool {
	res, err := c.runOnConn(ctx, rc, false, "PING")
	if err != nil {
		return false
	}
	s, ok := res.(string)
	return ok && strings.EqualFold(s, "PONG")
}

// releaseConn returns a connection to the pool, or closes it when it is
// unhealthy, the pool is full, or the client is closed.
func (c *redisTCPClient) releaseConn(rc *redisConn, addr string, healthy bool) {
	if rc == nil {
		return
	}
	if !healthy {
		_ = rc.Close()
		return
	}
	_ = rc.SetDeadline(time.Time{})
	c.mu.Lock()
	if c.closed || len(c.idle) >= c.poolSize {
		c.mu.Unlock()
		_ = rc.Close()
		return
	}
	c.idle = append(c.idle, pooledRedisConn{rc: rc, addr: addr, idleSince: time.Now()})
	c.mu.Unlock()
}

func isRedisServerError(err error) bool {
	var se *redisServerError
	return errors.As(err, &se)
}

// runOnConn applies the I/O deadline (default timeout or the caller's
// context deadline, whichever is sooner) and runs one command.
func (c *redisTCPClient) runOnConn(ctx context.Context, rc *redisConn, asking bool, args ...string) (any, error) {
	if err := c.setConnDeadline(rc.Conn, ctx); err != nil {
		return nil, err
	}
	if asking {
		if _, err := c.doConn(rc, "ASKING"); err != nil {
			return nil, err
		}
	}
	return c.doConn(rc, args...)
}

func (c *redisTCPClient) do(ctx context.Context, args ...string) (res any, err error) {
	const maxHops = 5
	addr := c.currentAddress()
	asking := false
	sentinelRefreshed := false

	for hop := 0; hop <= maxHops; hop++ {
		rc, reused, derr := c.acquireConn(ctx, addr)
		if derr != nil {
			if c.sentinelMasterName != "" && !sentinelRefreshed {
				sentinelRefreshed = true
				if newMaster, rerr := c.resolveSentinelMaster(ctx); rerr == nil {
					addr = newMaster
					continue
				}
			}
			return nil, derr
		}
		sendAsking := asking
		asking = false
		res, err = c.runOnConn(ctx, rc, sendAsking, args...)
		if err != nil && reused && ctx.Err() == nil && !isRedisServerError(err) {
			// The pooled connection was closed or went stale. Replace it and
			// retry once on a fresh connection before reporting the error.
			_ = rc.Close()
			rc = nil
			if fresh, ferr := c.dialAddr(addr); ferr == nil {
				rc = fresh
				res, err = c.runOnConn(ctx, rc, sendAsking, args...)
			}
		}
		c.releaseConn(rc, addr, err == nil || isRedisServerError(err))
		if err == nil {
			return res, nil
		}
		msg := err.Error()
		if c.sentinelMasterName != "" && !sentinelRefreshed && strings.HasPrefix(msg, "READONLY") {
			sentinelRefreshed = true
			if newMaster, rerr := c.resolveSentinelMaster(ctx); rerr == nil {
				addr = newMaster
				continue
			}
		}
		if target, isAsk, ok := parseClusterRedirect(msg); ok {
			addr = target
			asking = isAsk
			if !isAsk && c.cluster {
				c.mu.Lock()
				c.address = target
				c.mu.Unlock()
			}
			continue
		}
		return nil, err
	}
	return nil, err
}

func parseClusterRedirect(errMsg string) (addr string, asking bool, ok bool) {
	fields := strings.Fields(errMsg)
	if len(fields) != 3 {
		return "", false, false
	}
	switch fields[0] {
	case "MOVED":
		return fields[2], false, true
	case "ASK":
		return fields[2], true, true
	default:
		return "", false, false
	}
}

func (c *redisTCPClient) doConn(rc *redisConn, args ...string) (any, error) {
	if _, err := rc.Write(encodeRESPCommand(args...)); err != nil {
		return nil, err
	}
	return rc.dec.read()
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
	addr := c.currentAddress()
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		rc, reused, err := c.acquireConn(ctx, addr)
		if err != nil {
			return nil, err
		}
		results, err := c.pipelineOnConn(ctx, rc, cmds)
		if err == nil {
			c.releaseConn(rc, addr, true)
			return results, nil
		}
		lastErr = err
		c.releaseConn(rc, addr, false)
		if attempt == 0 && reused && ctx.Err() == nil {
			continue
		}
		return nil, err
	}
	return nil, lastErr
}

func (c *redisTCPClient) pipelineOnConn(ctx context.Context, rc *redisConn, cmds [][]string) ([]any, error) {
	if err := c.setConnDeadline(rc.Conn, ctx); err != nil {
		return nil, err
	}
	var buf strings.Builder
	for _, cmd := range cmds {
		buf.Write(encodeRESPCommand(cmd...))
	}
	if _, err := rc.Write([]byte(buf.String())); err != nil {
		return nil, err
	}
	results := make([]any, len(cmds))
	for i := range cmds {
		res, rerr := rc.dec.read()
		if rerr != nil {
			if isRedisServerError(rerr) {
				results[i] = rerr
				continue
			}
			return nil, rerr
		}
		results[i] = res
	}
	return results, nil
}

// respDecoder reads RESP values through a buffered reader with hard limits on
// the sizes and nesting depth a server may ask the client to allocate.
type respDecoder struct {
	br     *bufio.Reader
	limits RESPLimits
}

func newRESPDecoder(br *bufio.Reader, limits RESPLimits) *respDecoder {
	return &respDecoder{br: br, limits: limits.withDefaults()}
}

func (d *respDecoder) read() (any, error) {
	return d.readValue(0)
}

func (d *respDecoder) readValue(depth int) (any, error) {
	if depth > d.limits.MaxNestingDepth {
		return nil, fmt.Errorf("resp: nesting depth exceeds limit %d", d.limits.MaxNestingDepth)
	}
	prefix, err := d.br.ReadByte()
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+':
		return d.readLine()
	case '-':
		line, err := d.readLine()
		if err != nil {
			return nil, err
		}
		return nil, &redisServerError{msg: line}
	case ':':
		line, err := d.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP integer %q: %w", line, err)
		}
		return n, nil
	case '$':
		line, err := d.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP bulk length %q: %w", line, err)
		}
		if n == -1 {
			return nil, nil
		}
		if n < 0 {
			return nil, fmt.Errorf("invalid RESP bulk length %d", n)
		}
		if n > d.limits.MaxBulkBytes {
			return nil, fmt.Errorf("resp: bulk length %d exceeds limit %d", n, d.limits.MaxBulkBytes)
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(d.br, data); err != nil {
			return nil, err
		}
		var term [2]byte
		if _, err := io.ReadFull(d.br, term[:]); err != nil {
			return nil, err
		}
		if term[0] != '\r' || term[1] != '\n' {
			return nil, errors.New("resp: bulk string missing CRLF terminator")
		}
		return string(data), nil
	case '*':
		line, err := d.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(line)
		if err != nil {
			return nil, fmt.Errorf("invalid RESP array length %q: %w", line, err)
		}
		if n == -1 {
			return nil, nil
		}
		if n < 0 {
			return nil, fmt.Errorf("invalid RESP array length %d", n)
		}
		if n > d.limits.MaxArrayLen {
			return nil, fmt.Errorf("resp: array length %d exceeds limit %d", n, d.limits.MaxArrayLen)
		}
		capHint := n
		if capHint > 64 {
			capHint = 64
		}
		out := make([]any, 0, capHint)
		for i := 0; i < n; i++ {
			v, err := d.readValue(depth + 1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown RESP type %q", prefix)
	}
}

func (d *respDecoder) readLine() (string, error) {
	var line []byte
	for {
		chunk, err := d.br.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > d.limits.MaxLineBytes {
			return "", fmt.Errorf("resp: line exceeds limit %d bytes", d.limits.MaxLineBytes)
		}
		if err == nil {
			break
		}
		if err != bufio.ErrBufferFull {
			return "", err
		}
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", errors.New("resp: malformed line terminator")
	}
	return string(line[:len(line)-2]), nil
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

func (c *redisTCPClient) Close() error {
	c.mu.Lock()
	c.closed = true
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	var errs []error
	for _, pc := range idle {
		if err := pc.rc.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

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
