package rpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
)

// Defaults for a failover pool. The health probe interval is deliberately
// slower than a ledger close: probing a recovered or lagging endpoint is
// maintenance, not part of the streaming hot path.
const (
	DefaultPoolHealthInterval  = 30 * time.Second
	DefaultPoolHealthTimeout   = 5 * time.Second
	DefaultPoolFailureCooldown = 30 * time.Second
	DefaultPoolMaxLag          = uint32(10)
)

// DefaultPoolBackoff constants tune the retry delays used when probing pool
// endpoints that have fallen out of rotation.
const (
	DefaultPoolBackoffInitial = 500 * time.Millisecond
	DefaultPoolBackoffMax     = 30 * time.Second
	DefaultPoolBackoffFactor  = 2.0
	DefaultPoolBackoffJitter  = true
)

// EndpointState describes the current routing state of one endpoint in a Pool.
type EndpointState string

const (
	// EndpointStateHealthy indicates the endpoint is reachable and within the
	// configured maximum ledger lag of the pool's best known head.
	EndpointStateHealthy EndpointState = "healthy"
	// EndpointStateLagging indicates the endpoint is reachable, but its latest
	// known ledger is more than MaxLag ledgers behind the pool's best head.
	EndpointStateLagging EndpointState = "lagging"
	// EndpointStateUnhealthy indicates the endpoint recently failed a retryable
	// request or health probe and is cooling down.
	EndpointStateUnhealthy EndpointState = "unhealthy"
)

// EndpointStatus is a point-in-time snapshot of one pooled endpoint's health,
// ledger head, retention floor, lag behind the pool's best head, and state.
type EndpointStatus struct {
	URL          string
	State        EndpointState
	Healthy      bool
	LatestLedger uint32
	OldestLedger uint32
	Lag          uint32
	Failures     int
}

// PoolOption configures an RPC Pool.
type PoolOption func(*Pool)

// WithPoolClientFactory overrides how a client is constructed for each URL.
// Tests use it to inject in-memory servers; production code normally leaves it
// unset and gets the SDK-backed client.
func WithPoolClientFactory(f func(url string) Client) PoolOption {
	return func(p *Pool) {
		if f != nil {
			p.factory = f
		}
	}
}

// WithPoolHealthInterval sets how often unhealthy or lagging endpoints are
// probed. A value of zero disables the background probe entirely, which is
// useful for a short-lived CLI invocation and for deterministic tests.
func WithPoolHealthInterval(d time.Duration) PoolOption {
	return func(p *Pool) { p.healthInterval = d }
}

// WithPoolHealthTimeout bounds a single health probe.
func WithPoolHealthTimeout(d time.Duration) PoolOption {
	return func(p *Pool) {
		if d > 0 {
			p.healthTimeout = d
		}
	}
}

// WithPoolFailureCooldown sets how long a failed endpoint is skipped before it
// is eligible to serve traffic again. During the cooldown it is still probed
// in the background.
func WithPoolFailureCooldown(d time.Duration) PoolOption {
	return func(p *Pool) {
		if d > 0 {
			p.failureCooldown = d
		}
	}
}

// WithPoolBackoff sets the retry backoff configuration for pool endpoint
// recovery. This controls exponential backoff with jitter used when probing
// unhealthy endpoints, helping prevent thundering herd problems during network
// partitions.
func WithPoolBackoff(initial, maxDelay time.Duration, factor float64, jitter bool) PoolOption {
	return func(p *Pool) {
		p.backoffInitial = initial
		p.backoffMax = maxDelay
		p.backoffFactor = factor
		p.backoffJitter = jitter
	}
}

// WithPoolMaxLag sets the maximum number of ledgers an endpoint may trail the
// best known chain head before being marked lagging and excluded from routing.
// Zero keeps DefaultPoolMaxLag.
func WithPoolMaxLag(ledgers uint32) PoolOption {
	return func(p *Pool) {
		if ledgers > 0 {
			p.maxLag = ledgers
		}
	}
}

// WithPoolSRVRefresh enables periodic SRV record refresh for the given domain.
// The pool re-resolves the SRV records on the given interval and adds/removes
// endpoints accordingly, preserving state for endpoints that remain.
func WithPoolSRVRefresh(domain, scheme string, interval time.Duration, resolver SRVResolver) PoolOption {
	return func(p *Pool) {
		p.srvDomain = domain
		p.srvScheme = scheme
		p.srvRefreshInterval = interval
		if resolver != nil {
			p.srvResolver = resolver
		}
	}
}

// poolClock abstracts wall-clock sleeping for deterministic unit tests.
type poolClock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

type realPoolClock struct{}

func (realPoolClock) Now() time.Time { return time.Now() }

func (realPoolClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// endpoint is one member of a Pool and its mutable health and ledger state.
type endpoint struct {
	url    string
	client Client

	healthy       bool
	failures      int
	cooldownUntil time.Time

	latestLedger uint32
	oldestLedger uint32
}

// Pool is a Client that spreads requests over several RPC endpoints with
// automatic failover and ledger-aware routing.
//
// For cursor-bearing stream calls (GetEvents, GetEventsBatch, GetLedgers,
// GetTransactions), Pool tracks each endpoint's observed latestLedger and
// oldestLedger, prefers sticky routing to the same healthy, current endpoint,
// excludes endpoints lagging more than MaxLag ledgers behind the best known
// head, and fails over to another healthy endpoint if the chosen one has a
// shorter retention window than the cursor ledger.
//
// For stateless calls (such as GetLatestLedger), calls are distributed
// round-robin across healthy non-lagging endpoints. Permanent errors and
// context cancellations are returned immediately without trying other
// endpoints.
//
// When every endpoint is cooling down, one is still tried rather than failing
// without a request. A stale health mark is far more likely than a complete
// outage, and the call itself is the authoritative check.
//
// A background goroutine probes unhealthy and lagging endpoints and restores
// them as they recover. Close stops it and waits, so a Pool never leaks a
// goroutine.
//
// See docs/guides/rpc_pooling_and_failover.md for operator configuration,
// rate-limit handling, and ledger-aware routing details.
type Pool struct {
	mu               sync.Mutex
	endpoints        []*endpoint
	next             int
	probeNext        int
	sticky           *endpoint
	bestLatestLedger uint32

	factory         func(url string) Client
	healthInterval  time.Duration
	healthTimeout   time.Duration
	failureCooldown time.Duration
	maxLag          uint32
	backoffInitial  time.Duration
	backoffMax      time.Duration
	backoffFactor   float64
	backoffJitter   bool
	clock           poolClock

	// SRV refresh state.
	srvDomain          string
	srvScheme          string
	srvRefreshInterval time.Duration
	srvResolver        SRVResolver

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// NewPool returns a Pool over the given URLs.
//
// At least one URL is required. Duplicate and blank URLs are ignored so a
// value like "a,,b" does not create an endpoint that can never work.
func NewPool(urls []string, opts ...PoolOption) (*Pool, error) {
	p := &Pool{
		factory: func(url string) Client {
			return New(url, 30*time.Second)
		},
		healthInterval:  DefaultPoolHealthInterval,
		healthTimeout:   DefaultPoolHealthTimeout,
		failureCooldown: DefaultPoolFailureCooldown,
		maxLag:          DefaultPoolMaxLag,
		backoffInitial:  DefaultPoolBackoffInitial,
		backoffMax:      DefaultPoolBackoffMax,
		backoffFactor:   DefaultPoolBackoffFactor,
		backoffJitter:   DefaultPoolBackoffJitter,
		clock:           realPoolClock{},
		srvResolver:     DefaultSRVResolver,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}

	seen := make(map[string]bool, len(urls))
	for _, raw := range urls {
		u := strings.TrimSpace(raw)
		if u == "" || seen[u] {
			continue
		}
		seen[u] = true
		p.endpoints = append(p.endpoints, &endpoint{
			url:     u,
			client:  p.factory(u),
			healthy: true,
		})
	}
	if len(p.endpoints) == 0 {
		return nil, fmt.Errorf("rpc pool: at least one endpoint URL is required")
	}

	p.ctx, p.cancel = context.WithCancel(context.Background())
	if p.healthInterval > 0 {
		p.wg.Add(1)
		go p.healthLoop()
	}
	if p.srvDomain != "" && p.srvRefreshInterval > 0 {
		p.wg.Add(1)
		go p.srvRefreshLoop()
	}
	return p, nil
}

// Close stops the health probe and releases every underlying client.
// It is safe to call more than once.
func (p *Pool) Close() error {
	p.closeOnce.Do(func() {
		p.cancel()
		p.wg.Wait()

		var errs []error
		for _, ep := range p.endpoints {
			if closer, ok := ep.client.(io.Closer); ok {
				if err := closer.Close(); err != nil {
					errs = append(errs, fmt.Errorf("%s: %w", ep.url, err))
				}
			}
		}
		p.closeErr = errors.Join(errs...)
	})
	return p.closeErr
}

// Healthy reports how many endpoints are currently healthy and not lagging.
func (p *Pool) Healthy() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	n := 0
	for _, ep := range p.endpoints {
		if ep.healthy && !p.isLaggingLocked(ep) {
			n++
		}
	}
	return n
}

// URLs returns the endpoints in pool order.
func (p *Pool) URLs() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]string, 0, len(p.endpoints))
	for _, ep := range p.endpoints {
		out = append(out, ep.url)
	}
	return out
}

// Status returns a snapshot of every endpoint's ledger head, retention floor,
// lag behind the pool's best head, and routing state in pool order.
func (p *Pool) Status() []EndpointStatus {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]EndpointStatus, len(p.endpoints))
	for i, ep := range p.endpoints {
		lag := p.lagLocked(ep)
		state := EndpointStateHealthy
		if !ep.healthy {
			state = EndpointStateUnhealthy
		} else if p.isLaggingLocked(ep) {
			state = EndpointStateLagging
		}
		out[i] = EndpointStatus{
			URL:          ep.url,
			State:        state,
			Healthy:      state == EndpointStateHealthy,
			LatestLedger: ep.latestLedger,
			OldestLedger: ep.oldestLedger,
			Lag:          lag,
			Failures:     ep.failures,
		}
	}
	return out
}

// RetainsLedger reports whether at least one healthy, non-lagging endpoint in
// the pool retains ledger (or has not yet reported a retention floor).
func (p *Pool) RetainsLedger(ledger uint32) bool {
	if ledger == 0 {
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, ep := range p.endpoints {
		if !ep.healthy || p.isLaggingLocked(ep) {
			continue
		}
		if ep.oldestLedger == 0 || ep.oldestLedger <= ledger {
			return true
		}
	}
	return false
}

// RefreshEndpoints replaces all current endpoints with the given URLs.
// It preserves health state for endpoints that appear in the new list and
// closes endpoints that are removed.
func (p *Pool) RefreshEndpoints(urls []string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	seen := make(map[string]bool, len(urls))
	for _, u := range urls {
		seen[strings.TrimSpace(u)] = true
	}

	// Copy health state from old endpoints that are still present.
	oldState := make(map[string]*endpoint)
	for _, ep := range p.endpoints {
		oldState[ep.url] = ep
	}

	// Build new endpoint list.
	newEndpoints := make([]*endpoint, 0, len(urls))
	for _, raw := range urls {
		u := strings.TrimSpace(raw)
		if u == "" || contains(newEndpoints, u) {
			continue
		}
		ep := &endpoint{
			url:     u,
			client:  p.factory(u),
			healthy: true,
		}
		// Preserve state for endpoints that remain.
		if old, ok := oldState[u]; ok {
			ep.healthy = old.healthy
			ep.failures = old.failures
			ep.cooldownUntil = old.cooldownUntil
			ep.latestLedger = old.latestLedger
			ep.oldestLedger = old.oldestLedger
			// Reuse the existing client.
			ep.client = old.client
		}
		newEndpoints = append(newEndpoints, ep)
	}

	// Close endpoints that are no longer in the set.
	for _, oldEp := range p.endpoints {
		if !seen[oldEp.url] {
			if closer, ok := oldEp.client.(io.Closer); ok {
				_ = closer.Close()
			}
		}
	}

	p.endpoints = newEndpoints
}

// contains checks if a slice of endpoints contains an endpoint with the given URL.
func contains(eps []*endpoint, url string) bool {
	for _, ep := range eps {
		if ep.url == url {
			return true
		}
	}
	return false
}

// HealthCheck probes every unhealthy or lagging endpoint once, in round-robin
// order. Healthy, current endpoints are left alone because they are already
// carrying traffic.
func (p *Pool) HealthCheck(ctx context.Context) {
	p.mu.Lock()
	start := p.probeNext
	p.probeNext++
	eps := make([]*endpoint, len(p.endpoints))
	copy(eps, p.endpoints)
	p.mu.Unlock()

	for i := range eps {
		ep := eps[(start+i)%len(eps)]
		if p.isHealthyAndCurrent(ep) {
			continue
		}
		p.probeEndpoint(ctx, ep)
	}
	// Apply exponential backoff with jitter before the next probe cycle, but
	// only while endpoints are still down: there is nothing to spread out once
	// the pool has recovered, and sleeping then would only delay live traffic.
	if p.backoffInitial > 0 {
		if failures, down := p.failureState(); down {
			if sleepErr := p.clock.Sleep(ctx, p.backoffDelay(failures)); sleepErr != nil {
				return
			}
		}
	}
}

func (p *Pool) probeEndpoint(ctx context.Context, ep *endpoint) {
	probeCtx, cancel := context.WithTimeout(ctx, p.healthTimeout)
	defer cancel()

	if hc, ok := ep.client.(HealthClient); ok {
		resp, err := hc.GetHealth(probeCtx)
		if err == nil {
			p.recordLedgerInfo(ep, resp.LatestLedger, resp.OldestLedger)
			status := strings.TrimSpace(resp.Status)
			if status == "" || strings.EqualFold(status, HealthStatusHealthy) {
				p.markSuccess(ep)
			} else {
				p.markFailure(ep, fmt.Errorf("%w: %s", ErrUnhealthyStatus, status))
			}
			return
		}
		if !errors.Is(err, ErrHealthUnsupported) {
			p.markFailure(ep, err)
			return
		}
	}

	resp, err := ep.client.GetLatestLedger(probeCtx)
	if err == nil {
		p.recordLedgerInfo(ep, resp.Sequence, 0)
		p.markSuccess(ep)
	} else {
		p.markFailure(ep, err)
	}
}

// failureState reports the highest failure count across the pool and whether
// any endpoint is currently marked unhealthy, both read under the lock that
// guards the endpoints: HealthCheck runs concurrently with the streaming
// calls that keep adjusting them.
func (p *Pool) failureState() (failures int, down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, ep := range p.endpoints {
		if !ep.healthy {
			down = true
		}
		if ep.failures > failures {
			failures = ep.failures
		}
	}
	return failures, down
}

// backoffDelay computes the delay before the next probe of a failing
// endpoint: exponential in the failure count, capped at backoffMax, and
// jittered so that pools which lost the same partition do not reconnect in
// lockstep.
func (p *Pool) backoffDelay(failureCount int) time.Duration {
	attempt := failureCount + 1
	initial := p.backoffInitial
	maxDelay := p.backoffMax
	factor := p.backoffFactor

	if initial <= 0 {
		initial = DefaultPoolBackoffInitial
	}
	if maxDelay <= 0 {
		maxDelay = DefaultPoolBackoffMax
	}
	if factor < 1 {
		factor = 2
	}

	d := float64(initial)
	for range attempt - 1 {
		d *= factor
		if d >= float64(maxDelay) {
			d = float64(maxDelay)
			break
		}
	}
	if d > float64(maxDelay) {
		d = float64(maxDelay)
	}

	if p.backoffJitter {
		d = d/2 + d/2*rand.Float64()
	}
	return time.Duration(d)
}

func (p *Pool) healthLoop() {
	defer p.wg.Done()

	ticker := time.NewTicker(p.healthInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.HealthCheck(p.ctx)
		}
	}
}

func (p *Pool) srvRefreshLoop() {
	defer p.wg.Done()

	ticker := time.NewTicker(p.srvRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			resolved, err := ResolveSRV(p.srvDomain, p.srvScheme)
			if err != nil {
				continue
			}
			p.RefreshEndpoints(resolved)
		}
	}
}

// GetEvents implements Client.
func (p *Pool) GetEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	target := eventsRequestLedger(req)
	return poolCallLedger(p, ctx, "getEvents", target,
		func(c Client) (protocol.GetEventsResponse, error) {
			return c.GetEvents(ctx, req)
		},
		func(resp protocol.GetEventsResponse) (uint32, uint32) {
			return resp.LatestLedger, resp.OldestLedger
		},
	)
}

// GetEventsBatch implements Client. A batch that fails on one endpoint is
// retried whole on the next: the endpoints share no cursor state, so a
// half-completed batch cannot be resumed elsewhere.
func (p *Pool) GetEventsBatch(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error) {
	var target uint32
	for _, req := range reqs {
		if l := eventsRequestLedger(req); l > 0 && (target == 0 || l < target) {
			target = l
		}
	}
	return poolCallLedger(p, ctx, "getEventsBatch", target,
		func(c Client) ([]protocol.GetEventsResponse, error) {
			return c.GetEventsBatch(ctx, reqs)
		},
		func(resps []protocol.GetEventsResponse) (uint32, uint32) {
			var latest, oldest uint32
			for _, r := range resps {
				if r.LatestLedger > latest {
					latest = r.LatestLedger
				}
				if r.OldestLedger > 0 && (oldest == 0 || r.OldestLedger > oldest) {
					oldest = r.OldestLedger
				}
			}
			return latest, oldest
		},
	)
}

// GetLedgers implements Client.
func (p *Pool) GetLedgers(ctx context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error) {
	target := req.StartLedger
	if req.Pagination != nil && req.Pagination.Cursor != "" {
		if parsed, err := strconv.ParseUint(req.Pagination.Cursor, 10, 32); err == nil && parsed > 0 {
			target = uint32(parsed)
		}
	}
	return poolCallLedger(p, ctx, "getLedgers", target,
		func(c Client) (protocol.GetLedgersResponse, error) {
			return c.GetLedgers(ctx, req)
		},
		func(resp protocol.GetLedgersResponse) (uint32, uint32) {
			return resp.LatestLedger, resp.OldestLedger
		},
	)
}

// GetTransaction implements Client.
func (p *Pool) GetTransaction(ctx context.Context, req protocol.GetTransactionRequest) (protocol.GetTransactionResponse, error) {
	return poolCallLedger(p, ctx, "getTransaction", 0,
		func(c Client) (protocol.GetTransactionResponse, error) {
			return c.GetTransaction(ctx, req)
		},
		func(resp protocol.GetTransactionResponse) (uint32, uint32) {
			return resp.LatestLedger, resp.OldestLedger
		},
	)
}

// GetTransactions implements Client.
func (p *Pool) GetTransactions(ctx context.Context, req protocol.GetTransactionsRequest) (protocol.GetTransactionsResponse, error) {
	target := req.StartLedger
	if req.Pagination != nil && req.Pagination.Cursor != "" {
		if parsed, err := strconv.ParseUint(req.Pagination.Cursor, 10, 64); err == nil && parsed > 0 {
			if l := uint32(parsed >> 32); l > 0 {
				target = l
			}
		}
	}
	return poolCallLedger(p, ctx, "getTransactions", target,
		func(c Client) (protocol.GetTransactionsResponse, error) {
			return c.GetTransactions(ctx, req)
		},
		func(resp protocol.GetTransactionsResponse) (uint32, uint32) {
			return resp.LatestLedger, resp.OldestLedger
		},
	)
}

// SimulateTransaction implements Client.
func (p *Pool) SimulateTransaction(ctx context.Context, req protocol.SimulateTransactionRequest) (protocol.SimulateTransactionResponse, error) {
	return poolCallLedger(p, ctx, "simulateTransaction", 0,
		func(c Client) (protocol.SimulateTransactionResponse, error) {
			return c.SimulateTransaction(ctx, req)
		},
		func(resp protocol.SimulateTransactionResponse) (uint32, uint32) {
			return resp.LatestLedger, 0
		},
	)
}

// GetLatestLedger implements Client.
func (p *Pool) GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error) {
	return poolCallLedger(p, ctx, "getLatestLedger", 0,
		func(c Client) (protocol.GetLatestLedgerResponse, error) {
			return c.GetLatestLedger(ctx)
		},
		func(resp protocol.GetLatestLedgerResponse) (uint32, uint32) {
			return resp.Sequence, 0
		},
	)
}

// GetLedgerEntries implements LedgerEntriesClient for a failover pool.
func (p *Pool) GetLedgerEntries(ctx context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	return poolCallLedger(p, ctx, "getLedgerEntries", 0,
		func(c Client) (protocol.GetLedgerEntriesResponse, error) {
			entries, ok := c.(LedgerEntriesClient)
			if !ok {
				return protocol.GetLedgerEntriesResponse{}, Permanent(fmt.Errorf(
					"pooled endpoint does not implement LedgerEntriesClient"))
			}
			return entries.GetLedgerEntries(ctx, req)
		},
		func(resp protocol.GetLedgerEntriesResponse) (uint32, uint32) {
			return resp.LatestLedger, 0
		},
	)
}

// GetNetwork implements NetworkClient for a failover pool.
func (p *Pool) GetNetwork(ctx context.Context) (protocol.GetNetworkResponse, error) {
	return poolCallLedger(p, ctx, "getNetwork", 0,
		func(c Client) (protocol.GetNetworkResponse, error) {
			netClient, ok := c.(NetworkClient)
			if !ok {
				return protocol.GetNetworkResponse{}, Permanent(fmt.Errorf("pooled endpoint does not implement NetworkClient"))
			}
			return netClient.GetNetwork(ctx)
		},
		nil,
	)
}

// GetVersionInfo implements VersionInfoClient for a failover pool.
func (p *Pool) GetVersionInfo(ctx context.Context) (protocol.GetVersionInfoResponse, error) {
	return poolCallLedger(p, ctx, "getVersionInfo", 0,
		func(c Client) (protocol.GetVersionInfoResponse, error) {
			vc, ok := c.(VersionInfoClient)
			if !ok {
				return protocol.GetVersionInfoResponse{}, Permanent(fmt.Errorf("pooled endpoint does not implement VersionInfoClient"))
			}
			return vc.GetVersionInfo(ctx)
		},
		nil,
	)
}

// ProbeVersionInfo calls GetVersionInfo once on each configured endpoint in
// the pool that implements VersionInfoClient.
func (p *Pool) ProbeVersionInfo(ctx context.Context) []EndpointVersionInfo {
	p.mu.Lock()
	endpoints := make([]*endpoint, len(p.endpoints))
	copy(endpoints, p.endpoints)
	p.mu.Unlock()

	results := make([]EndpointVersionInfo, 0, len(endpoints))
	for _, ep := range endpoints {
		vc, ok := ep.client.(VersionInfoClient)
		if !ok {
			continue
		}
		info, err := vc.GetVersionInfo(ctx)
		results = append(results, EndpointVersionInfo{
			Endpoint: ep.url,
			Info:     info,
			Err:      err,
		})
	}
	return results
}

// GetHealth implements HealthClient, so the health command works when
// --rpc-url is repeated. Failover, cooldowns and permanent-error handling are
// the same as for every other pooled call.
func (p *Pool) GetHealth(ctx context.Context) (protocol.GetHealthResponse, error) {
	return poolCallLedger(p, ctx, "getHealth", 0,
		func(c Client) (protocol.GetHealthResponse, error) {
			health, ok := c.(HealthClient)
			if !ok {
				return protocol.GetHealthResponse{}, Permanent(fmt.Errorf(
					"%w: pooled endpoint does not implement HealthClient", ErrHealthUnsupported))
			}
			return health.GetHealth(ctx)
		},
		func(resp protocol.GetHealthResponse) (uint32, uint32) {
			return resp.LatestLedger, resp.OldestLedger
		},
	)
}

func eventsRequestLedger(req protocol.GetEventsRequest) uint32 {
	if req.Pagination != nil && req.Pagination.Cursor != nil && req.Pagination.Cursor.Ledger > 0 {
		return req.Pagination.Cursor.Ledger
	}
	return req.StartLedger
}

func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func (p *Pool) lagLocked(ep *endpoint) uint32 {
	if ep.latestLedger == 0 || p.bestLatestLedger <= ep.latestLedger {
		return 0
	}
	return p.bestLatestLedger - ep.latestLedger
}

func (p *Pool) isLaggingLocked(ep *endpoint) bool {
	return p.maxLag > 0 && p.lagLocked(ep) > p.maxLag
}

func (p *Pool) coversLedgerLocked(ep *endpoint, ledger uint32) bool {
	if ledger == 0 {
		return true
	}
	if ep.latestLedger > 0 && ep.latestLedger < ledger {
		return false
	}
	if ep.oldestLedger > 0 && ep.oldestLedger > ledger {
		return false
	}
	return true
}

func (p *Pool) recordLedgerInfo(ep *endpoint, latest, oldest uint32) {
	if latest == 0 && oldest == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if latest > 0 {
		ep.latestLedger = latest
		if latest > p.bestLatestLedger {
			p.bestLatestLedger = latest
		}
	}
	if oldest > 0 {
		ep.oldestLedger = oldest
	}
}

// isHealthyAndCurrent reports whether ep is healthy and not lagging.
func (p *Pool) isHealthyAndCurrent(ep *endpoint) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return ep.healthy && !p.isLaggingLocked(ep)
}

// markSuccess records a working endpoint and clears any cooldown.
func (p *Pool) markSuccess(ep *endpoint) {
	p.mu.Lock()
	defer p.mu.Unlock()

	ep.healthy = true
	ep.failures = 0
	ep.cooldownUntil = time.Time{}
}

// markFailure records a failed call. Only retryable failures take an endpoint
// out of rotation; an endpoint that returned a generic application error is
// still reachable, and the next call should be free to use it.
func (p *Pool) markFailure(ep *endpoint, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	ep.failures++
	if IsRetryable(err) {
		ep.healthy = false
		ep.cooldownUntil = p.clock.Now().Add(p.backoffDelay(ep.failures))
	}
	if p.sticky == ep {
		p.sticky = nil
	}
}

// hasAlternateCandidate reports whether there is at least one untried healthy,
// non-lagging endpoint that may cover targetLedger.
func (p *Pool) hasAlternateCandidate(tried map[*endpoint]bool, targetLedger uint32) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.clock.Now()
	for _, ep := range p.endpoints {
		if tried[ep] {
			continue
		}
		if !(ep.healthy || !now.Before(ep.cooldownUntil)) {
			continue
		}
		if p.isLaggingLocked(ep) {
			continue
		}
		if p.coversLedgerLocked(ep, targetLedger) {
			return true
		}
	}
	return false
}

// pick returns the next endpoint not already tried by this call.
//
// When targetLedger > 0, sticky routing keeps using the same healthy,
// non-lagging endpoint whose known ledger range covers targetLedger. When
// targetLedger == 0, healthy non-lagging endpoints are selected round-robin.
// If every endpoint is cooling down, the one closest to recovery is tried
// anyway.
func (p *Pool) pick(tried map[*endpoint]bool, targetLedger uint32) *endpoint {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.clock.Now()
	n := len(p.endpoints)

	// Tier 1: sticky endpoint for cursor-bearing stream calls.
	if targetLedger > 0 && p.sticky != nil && !tried[p.sticky] {
		ep := p.sticky
		if (ep.healthy || !now.Before(ep.cooldownUntil)) && !p.isLaggingLocked(ep) && p.coversLedgerLocked(ep, targetLedger) {
			return ep
		}
	}

	// Tier 2: healthy (or cooldown elapsed), non-lagging, covering targetLedger.
	for i := 0; i < n; i++ {
		idx := (p.next + i) % n
		ep := p.endpoints[idx]
		if tried[ep] {
			continue
		}
		if (ep.healthy || !now.Before(ep.cooldownUntil)) && !p.isLaggingLocked(ep) && p.coversLedgerLocked(ep, targetLedger) {
			p.next = (idx + 1) % n
			return ep
		}
	}

	// Tier 3: healthy (or cooldown elapsed), non-lagging, regardless of cached ledger range.
	if targetLedger > 0 {
		for i := 0; i < n; i++ {
			idx := (p.next + i) % n
			ep := p.endpoints[idx]
			if tried[ep] {
				continue
			}
			if (ep.healthy || !now.Before(ep.cooldownUntil)) && !p.isLaggingLocked(ep) {
				p.next = (idx + 1) % n
				return ep
			}
		}
	}

	// Tier 4: healthy (or cooldown elapsed), even if lagging.
	for i := 0; i < n; i++ {
		idx := (p.next + i) % n
		ep := p.endpoints[idx]
		if tried[ep] {
			continue
		}
		if ep.healthy || !now.Before(ep.cooldownUntil) {
			p.next = (idx + 1) % n
			return ep
		}
	}

	// Tier 5: all endpoints are cooling down; try the one closest to recovery.
	var best *endpoint
	for _, ep := range p.endpoints {
		if tried[ep] {
			continue
		}
		if best == nil || ep.cooldownUntil.Before(best.cooldownUntil) {
			best = ep
		}
	}
	if best != nil {
		for i, ep := range p.endpoints {
			if ep == best {
				p.next = (i + 1) % n
				break
			}
		}
	}
	return best
}

// poolCallLedger runs fn against successive endpoints until one succeeds with
// acceptable ledger coverage or every endpoint has been tried.
func poolCallLedger[T any](
	p *Pool,
	ctx context.Context,
	op string,
	targetLedger uint32,
	fn func(Client) (T, error),
	extractBounds func(T) (latest, oldest uint32),
) (T, error) {
	var zero T

	tried := make(map[*endpoint]bool, len(p.endpoints))
	var errs []error

	var fallback T
	var fallbackOldest uint32
	haveFallback := false

	for range p.endpoints {
		if err := ctx.Err(); err != nil {
			return zero, err
		}

		ep := p.pick(tried, targetLedger)
		if ep == nil {
			break
		}
		tried[ep] = true

		result, err := fn(ep.client)
		if err == nil {
			p.markSuccess(ep)
			var latest, oldest uint32
			if extractBounds != nil {
				latest, oldest = extractBounds(result)
				p.recordLedgerInfo(ep, latest, oldest)
			}

			// If this is a cursor-bearing call and the endpoint's retention
			// floor is newer than targetLedger (or its head is behind
			// targetLedger), try another healthy endpoint that can cover it
			// before returning a response that would trigger a false gap.
			if targetLedger > 0 && ((oldest > 0 && oldest > targetLedger) || (latest > 0 && latest < targetLedger)) {
				if !haveFallback || (oldest > 0 && (fallbackOldest == 0 || oldest < fallbackOldest)) {
					fallback = result
					fallbackOldest = oldest
					haveFallback = true
				}
				p.mu.Lock()
				if p.sticky == ep {
					p.sticky = nil
				}
				p.mu.Unlock()
				if p.hasAlternateCandidate(tried, targetLedger) {
					continue
				}
				return fallback, nil
			}

			if targetLedger > 0 {
				p.mu.Lock()
				if !p.isLaggingLocked(ep) {
					p.sticky = ep
				}
				p.mu.Unlock()
			}
			return result, nil
		}
		if IsPermanent(err) || isCancellation(err) {
			return zero, err
		}

		p.markFailure(ep, err)
		errs = append(errs, fmt.Errorf("%s: %w", ep.url, err))
	}

	if haveFallback {
		return fallback, nil
	}
	if len(errs) == 0 {
		return zero, fmt.Errorf("rpc pool: no endpoint available for %s", op)
	}
	return zero, fmt.Errorf("rpc pool: %s failed on %d endpoint(s): %w", op, len(errs), errors.Join(errs...))
}
