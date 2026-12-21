package rpc_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/stellar-optics/stellar-prism/pkg/rpc"
)

type poolFake struct {
	rpc.Client

	mu         sync.Mutex
	err        error
	latest     uint32
	oldest     uint32
	healthResp protocol.GetHealthResponse
	calls      int
	closed     int
}

func (f *poolFake) GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetLatestLedgerResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetLatestLedgerResponse{}, f.err
	}
	return protocol.GetLatestLedgerResponse{Sequence: f.latest}, nil
}

func (f *poolFake) GetHealth(ctx context.Context) (protocol.GetHealthResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetHealthResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetHealthResponse{}, f.err
	}
	resp := f.healthResp
	if resp.Status == "" {
		resp.Status = rpc.HealthStatusHealthy
	}
	if resp.LatestLedger == 0 {
		resp.LatestLedger = f.latest
	}
	if resp.OldestLedger == 0 {
		resp.OldestLedger = f.oldest
	}
	return resp, nil
}

func (f *poolFake) GetEvents(ctx context.Context, _ protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetEventsResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetEventsResponse{}, f.err
	}
	return protocol.GetEventsResponse{LatestLedger: f.latest, OldestLedger: f.oldest}, nil
}

func (f *poolFake) GetEventsBatch(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	out := make([]protocol.GetEventsResponse, 0, len(reqs))
	for range reqs {
		out = append(out, protocol.GetEventsResponse{LatestLedger: f.latest, OldestLedger: f.oldest})
	}
	return out, nil
}

func (f *poolFake) GetLedgers(ctx context.Context, _ protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetLedgersResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetLedgersResponse{}, f.err
	}
	return protocol.GetLedgersResponse{LatestLedger: f.latest, OldestLedger: f.oldest}, nil
}

func (f *poolFake) GetTransaction(ctx context.Context, _ protocol.GetTransactionRequest) (protocol.GetTransactionResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetTransactionResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetTransactionResponse{}, f.err
	}
	return protocol.GetTransactionResponse{LatestLedger: f.latest, OldestLedger: f.oldest}, nil
}

func (f *poolFake) GetTransactions(ctx context.Context, _ protocol.GetTransactionsRequest) (protocol.GetTransactionsResponse, error) {
	if err := ctx.Err(); err != nil {
		return protocol.GetTransactionsResponse{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return protocol.GetTransactionsResponse{}, f.err
	}
	return protocol.GetTransactionsResponse{LatestLedger: f.latest, OldestLedger: f.oldest}, nil
}

func (f *poolFake) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed++
	return nil
}

func (f *poolFake) setError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *poolFake) setLatest(latest uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.latest = latest
	if f.healthResp.LatestLedger != 0 {
		f.healthResp.LatestLedger = latest
	}
}

func (f *poolFake) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *poolFake) closeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func newFakePool(t *testing.T, fakes map[string]*poolFake, opts ...rpc.PoolOption) *rpc.Pool {
	t.Helper()

	urls := make([]string, 0, len(fakes))
	for url := range fakes {
		urls = append(urls, url)
	}
	sort.Strings(urls)
	opts = append([]rpc.PoolOption{
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(url string) rpc.Client {
			return fakes[url]
		}),
	}, opts...)

	p, err := rpc.NewPool(urls, opts...)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func TestPoolRejectsNoEndpoints(t *testing.T) {
	t.Parallel()

	if _, err := rpc.NewPool(nil); err == nil {
		t.Fatal("NewPool(nil) error = nil, want a validation failure")
	}
	if _, err := rpc.NewPool([]string{"", "   "}); err == nil {
		t.Fatal("NewPool(blank URLs) error = nil, want a validation failure")
	}
}

func TestPoolDeduplicatesURLs(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 7}
	p, err := rpc.NewPool(
		[]string{"https://a.example", " https://a.example ", "https://a.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(string) rpc.Client { return fake }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	if got := p.URLs(); len(got) != 1 {
		t.Fatalf("URLs() = %v, want one deduplicated endpoint", got)
	}
}

func TestPoolRoundRobins(t *testing.T) {
	t.Parallel()

	fakes := map[string]*poolFake{
		"https://a.example": {latest: 100},
		"https://b.example": {latest: 101},
		"https://c.example": {latest: 102},
	}
	p, err := rpc.NewPool([]string{"https://a.example", "https://b.example", "https://c.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(url string) rpc.Client { return fakes[url] }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	for range 9 {
		if _, err := p.GetLatestLedger(context.Background()); err != nil {
			t.Fatalf("GetLatestLedger() error = %v", err)
		}
	}
	for url, fake := range fakes {
		if got := fake.callCount(); got != 3 {
			t.Errorf("%s handled %d calls, want 3", url, got)
		}
	}
}

func TestPoolFailsOverAndSkipsUnhealthyEndpoint(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: errors.New("dial tcp: connection refused")}
	good := &poolFake{latest: 42}
	p := newFakePool(t, map[string]*poolFake{
		"https://bad.example":  bad,
		"https://good.example": good,
	})

	resp, err := p.GetLatestLedger(context.Background())
	if err != nil {
		t.Fatalf("GetLatestLedger() error = %v, want failover to succeed", err)
	}
	if resp.Sequence != 42 {
		t.Errorf("Sequence = %d, want 42 from the healthy endpoint", resp.Sequence)
	}
	if got := p.Healthy(); got != 1 {
		t.Errorf("Healthy() = %d, want 1 after the failure", got)
	}

	badCalls := bad.callCount()
	for range 3 {
		if _, err := p.GetLatestLedger(context.Background()); err != nil {
			t.Fatalf("GetLatestLedger() error = %v", err)
		}
	}
	if bad.callCount() != badCalls {
		t.Errorf("unhealthy endpoint was retried %d time(s) during cooldown", bad.callCount()-badCalls)
	}
}

func TestNewMultiFailoverAndHTTP500Recovery(t *testing.T) {
	t.Parallel()

	clientA := &poolFake{err: fmt.Errorf("HTTP 500 Internal Server Error"), healthResp: protocol.GetHealthResponse{Status: "unhealthy"}}
	clientB := &poolFake{latest: 12345, healthResp: protocol.GetHealthResponse{Status: "healthy", LatestLedger: 12345}}

	pool, err := rpc.NewMulti([]string{"http://rpc1.local", "http://rpc2.local"}, 5*time.Second,
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(u string) rpc.Client {
			if u == "http://rpc1.local" {
				return clientA
			}
			return clientB
		}),
	)
	if err != nil {
		t.Fatalf("NewMulti() error = %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	resp, err := pool.GetLatestLedger(context.Background())
	if err != nil {
		t.Fatalf("GetLatestLedger failover failed: %v", err)
	}
	if resp.Sequence != 12345 {
		t.Errorf("Sequence = %d, want 12345 from secondary", resp.Sequence)
	}

	statuses := pool.Status()
	if statuses[0].Healthy || statuses[0].State != rpc.EndpointStateUnhealthy {
		t.Errorf("primary status = %+v, want unhealthy after 500", statuses[0])
	}
	if !statuses[1].Healthy || statuses[1].State != rpc.EndpointStateHealthy {
		t.Errorf("secondary status = %+v, want healthy", statuses[1])
	}

	clientA.setError(nil)
	clientA.mu.Lock()
	clientA.latest = 12346
	clientA.healthResp = protocol.GetHealthResponse{Status: "healthy", LatestLedger: 12346}
	clientA.mu.Unlock()

	pool.HealthCheck(context.Background())

	statuses = pool.Status()
	if !statuses[0].Healthy || statuses[0].State != rpc.EndpointStateHealthy {
		t.Errorf("primary status after recovery = %+v, want healthy", statuses[0])
	}
}

func TestPoolRecoversEndpointThroughHealthCheck(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: errors.New("connection reset by peer")}
	good := &poolFake{latest: 9}
	p := newFakePool(t, map[string]*poolFake{
		"https://bad.example":  bad,
		"https://good.example": good,
	})

	if _, err := p.GetLatestLedger(context.Background()); err != nil {
		t.Fatalf("GetLatestLedger() error = %v", err)
	}
	if got := p.Healthy(); got != 1 {
		t.Fatalf("Healthy() = %d, want 1 before recovery", got)
	}

	bad.setError(nil)
	bad.setLatest(9)
	p.HealthCheck(context.Background())

	if got := p.Healthy(); got != 2 {
		t.Errorf("Healthy() = %d, want 2 after the probe succeeded", got)
	}
}

func TestPoolHealthCheckLeavesHealthyEndpointsAlone(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 1}
	p := newFakePool(t, map[string]*poolFake{"https://a.example": fake})

	p.HealthCheck(context.Background())
	if got := fake.callCount(); got != 0 {
		t.Errorf("probed a healthy endpoint %d time(s), want 0", got)
	}
}

func TestPoolPermanentErrorStopsFailover(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: rpc.Permanent(errors.New("invalid cursor"))}
	good := &poolFake{latest: 1}
	p := newFakePool(t, map[string]*poolFake{
		"https://bad.example":  bad,
		"https://good.example": good,
	})

	_, err := p.GetLatestLedger(context.Background())
	if !rpc.IsPermanent(err) {
		t.Fatalf("error = %v, want a permanent failure", err)
	}
	if got := good.callCount(); got != 0 {
		t.Errorf("tried another endpoint %d time(s) after a permanent error", got)
	}
}

func TestPoolReportsEveryEndpointFailure(t *testing.T) {
	t.Parallel()

	p := newFakePool(t, map[string]*poolFake{
		"https://a.example": {err: errors.New("503 Service Unavailable")},
		"https://b.example": {err: errors.New("504 Gateway Timeout")},
	})

	_, err := p.GetEvents(context.Background(), protocol.GetEventsRequest{})
	if err == nil {
		t.Fatal("GetEvents() error = nil, want an error")
	}
	for _, want := range []string{"https://a.example", "https://b.example"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
	if !rpc.IsRetryable(err) {
		t.Errorf("error = %v, want it to remain retryable for the tailer", err)
	}
}

func TestPoolReturnsCancellationWithoutTryingEndpoints(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 1}
	p := newFakePool(t, map[string]*poolFake{"https://a.example": fake})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := p.GetLatestLedger(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if got := fake.callCount(); got != 0 {
		t.Errorf("called the endpoint %d time(s) with a cancelled context", got)
	}
}

func TestPoolImplementsEveryClientMethod(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 11}
	p := newFakePool(t, map[string]*poolFake{"https://a.example": fake})

	if _, err := p.GetLedgers(context.Background(), protocol.GetLedgersRequest{}); err != nil {
		t.Errorf("GetLedgers() error = %v", err)
	}
	if _, err := p.GetTransaction(context.Background(), protocol.GetTransactionRequest{}); err != nil {
		t.Errorf("GetTransaction() error = %v", err)
	}
	if _, err := p.GetTransactions(context.Background(), protocol.GetTransactionsRequest{}); err != nil {
		t.Errorf("GetTransactions() error = %v", err)
	}
	if _, err := p.GetEventsBatch(context.Background(), make([]protocol.GetEventsRequest, 2)); err != nil {
		t.Errorf("GetEventsBatch() error = %v", err)
	}
	if got := fake.callCount(); got != 4 {
		t.Errorf("endpoint handled %d calls, want 4", got)
	}
}

func TestPoolGetEventsBatchFailsOverAndKeepsOrder(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: errors.New("dial tcp: connection refused")}
	good := &poolFake{latest: 7}
	p := newFakePool(t, map[string]*poolFake{
		"https://bad.example":  bad,
		"https://good.example": good,
	})

	responses, err := p.GetEventsBatch(context.Background(), make([]protocol.GetEventsRequest, 3))
	if err != nil {
		t.Fatalf("GetEventsBatch() error = %v, want failover to succeed", err)
	}
	if len(responses) != 3 {
		t.Fatalf("GetEventsBatch() returned %d responses, want one per request", len(responses))
	}
	for i, resp := range responses {
		if resp.LatestLedger != 7 {
			t.Errorf("responses[%d].LatestLedger = %d, want 7 from the healthy endpoint", i, resp.LatestLedger)
		}
	}
	if got := bad.callCount(); got != 1 {
		t.Errorf("unhealthy endpoint handled %d calls, want 1 before failover", got)
	}
}

func TestPoolGetEventsBatchIsRetryable(t *testing.T) {
	t.Parallel()

	p := newFakePool(t, map[string]*poolFake{
		"https://a.example": {err: errors.New("503 Service Unavailable")},
	})

	_, err := p.GetEventsBatch(context.Background(), make([]protocol.GetEventsRequest, 1))
	if err == nil {
		t.Fatal("GetEventsBatch() error = nil, want an error")
	}
	if !rpc.IsRetryable(err) {
		t.Errorf("error = %v, want it to remain retryable for the tailer", err)
	}
}

func TestPoolGetHealthFailsOver(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: errors.New("connection refused")}
	good := &poolFake{healthResp: protocol.GetHealthResponse{
		Status:       "healthy",
		LatestLedger: 99,
	}}
	p := newFakePool(t, map[string]*poolFake{
		"https://bad.example":  bad,
		"https://good.example": good,
	})

	var _ rpc.HealthClient = p

	resp, err := p.GetHealth(context.Background())
	if err != nil {
		t.Fatalf("GetHealth() error = %v, want failover to succeed", err)
	}
	if resp.Status != "healthy" || resp.LatestLedger != 99 {
		t.Errorf("GetHealth() = %+v, want the healthy endpoint's response", resp)
	}
	if got := p.Healthy(); got != 1 {
		t.Errorf("Healthy() = %d, want 1 after the failure", got)
	}
}

type closeErrFake struct {
	rpc.Client
	err error
}

func (f *closeErrFake) Close() error { return f.err }

func TestPoolGetHealthRejectsClientWithoutCapability(t *testing.T) {
	t.Parallel()

	p, err := rpc.NewPool([]string{"https://a.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(string) rpc.Client { return &closeErrFake{} }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	_, err = p.GetHealth(context.Background())
	if !errors.Is(err, rpc.ErrHealthUnsupported) {
		t.Fatalf("GetHealth() error = %v, want ErrHealthUnsupported", err)
	}
	if !rpc.IsPermanent(err) {
		t.Errorf("error = %v, want the missing capability to be permanent", err)
	}
}

func TestPoolOptionsIgnoreNonPositiveValues(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 1}
	p, err := rpc.NewPool([]string{"https://a.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolHealthTimeout(0),
		rpc.WithPoolFailureCooldown(0),
		rpc.WithPoolMaxLag(0),
		rpc.WithPoolClientFactory(func(string) rpc.Client { return fake }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	if _, err := p.GetLatestLedger(context.Background()); err != nil {
		t.Fatalf("GetLatestLedger() error = %v", err)
	}
}

func TestPoolTriesAnEndpointWhenAllAreCoolingDown(t *testing.T) {
	t.Parallel()

	bad := &poolFake{err: errors.New("connection refused")}
	p := newFakePool(t, map[string]*poolFake{"https://only.example": bad})

	if _, err := p.GetLatestLedger(context.Background()); err == nil {
		t.Fatal("first GetLatestLedger() error = nil, want a failure")
	}
	if got := bad.callCount(); got != 1 {
		t.Fatalf("endpoint handled %d calls after the first failure, want 1", got)
	}

	if _, err := p.GetLatestLedger(context.Background()); err == nil {
		t.Fatal("second GetLatestLedger() error = nil, want a failure")
	}
	if got := bad.callCount(); got != 2 {
		t.Errorf("endpoint handled %d calls while cooling down, want 2 (must still be tried)", got)
	}
}

func TestPoolCloseReportsClientCloseErrors(t *testing.T) {
	t.Parallel()

	failing := &closeErrFake{err: errors.New("boom")}
	p, err := rpc.NewPool([]string{"https://a.example"},
		rpc.WithPoolHealthInterval(0),
		rpc.WithPoolClientFactory(func(string) rpc.Client { return failing }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}

	if err := p.Close(); err == nil {
		t.Fatal("Close() error = nil, want the client close failure")
	} else if !strings.Contains(err.Error(), "boom") {
		t.Errorf("error = %v, want it to name the underlying failure", err)
	}
}

func TestPoolCloseStopsProbeAndClosesClients(t *testing.T) {
	t.Parallel()

	fake := &poolFake{latest: 1}
	p, err := rpc.NewPool([]string{"https://a.example"},
		rpc.WithPoolHealthInterval(time.Millisecond),
		rpc.WithPoolClientFactory(func(string) rpc.Client { return fake }))
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("second Close() error = %v, want idempotence", err)
	}
	if got := fake.closeCount(); got != 1 {
		t.Errorf("underlying client closed %d time(s), want 1", got)
	}
}

// TestPoolExcludesLaggingEndpointAndReinstatesWhenCaughtUp verifies that an
// endpoint lagging more than MaxLag ledgers behind the best known head is
// marked lagging, excluded from routing, and reinstated after catching up.
func TestPoolExcludesLaggingEndpointAndReinstatesWhenCaughtUp(t *testing.T) {
	t.Parallel()

	lagging := &poolFake{latest: 100, oldest: 50}
	current := &poolFake{latest: 130, oldest: 50}
	p := newFakePool(t, map[string]*poolFake{
		"https://a-lagging.example": lagging,
		"https://b-current.example": current,
	}, rpc.WithPoolMaxLag(10))

	// Observe both endpoints' heads via round-robin GetLatestLedger.
	if _, err := p.GetLatestLedger(context.Background()); err != nil {
		t.Fatalf("first GetLatestLedger() error = %v", err)
	}
	if _, err := p.GetLatestLedger(context.Background()); err != nil {
		t.Fatalf("second GetLatestLedger() error = %v", err)
	}

	// Now a-lagging is 30 ledgers behind b-current (> maxLag 10).
	statuses := p.Status()
	if statuses[0].State != rpc.EndpointStateLagging || statuses[0].Lag != 30 {
		t.Fatalf("lagging endpoint status = %+v, want state=lagging lag=30", statuses[0])
	}
	if statuses[1].State != rpc.EndpointStateHealthy || statuses[1].Lag != 0 {
		t.Fatalf("current endpoint status = %+v, want state=healthy lag=0", statuses[1])
	}
	if got := p.Healthy(); got != 1 {
		t.Fatalf("Healthy() = %d, want 1 while one endpoint is lagging", got)
	}

	// Subsequent calls must exclude the lagging endpoint.
	laggingCallsBefore := lagging.callCount()
	for range 5 {
		resp, err := p.GetLatestLedger(context.Background())
		if err != nil {
			t.Fatalf("GetLatestLedger() error = %v", err)
		}
		if resp.Sequence != 130 {
			t.Fatalf("Sequence = %d, want 130 from current endpoint", resp.Sequence)
		}
	}
	if lagging.callCount() != laggingCallsBefore {
		t.Errorf("lagging endpoint received %d calls while excluded, want 0", lagging.callCount()-laggingCallsBefore)
	}

	// Catch the lagging endpoint up and run HealthCheck to reinstate it.
	lagging.setLatest(128)
	p.HealthCheck(context.Background())

	statuses = p.Status()
	if statuses[0].State != rpc.EndpointStateHealthy || statuses[0].Lag != 2 {
		t.Fatalf("reinstated endpoint status = %+v, want state=healthy lag=2", statuses[0])
	}
	if got := p.Healthy(); got != 2 {
		t.Fatalf("Healthy() = %d, want 2 after catch-up", got)
	}

	// Verify reinstated endpoint receives traffic again.
	callsBefore := lagging.callCount()
	for range 4 {
		if _, err := p.GetLatestLedger(context.Background()); err != nil {
			t.Fatalf("GetLatestLedger() error = %v", err)
		}
	}
	if lagging.callCount() == callsBefore {
		t.Error("reinstated endpoint received 0 calls after catching up")
	}
}

// TestPoolStickyRoutingForCursorStreams verifies that cursor-bearing stream
// calls stick to the same healthy, current endpoint rather than bouncing
// across nodes on every page.
func TestPoolStickyRoutingForCursorStreams(t *testing.T) {
	t.Parallel()

	epA := &poolFake{latest: 200, oldest: 100}
	epB := &poolFake{latest: 200, oldest: 100}
	p := newFakePool(t, map[string]*poolFake{
		"https://a.example": epA,
		"https://b.example": epB,
	})

	for ledger := uint32(110); ledger < 116; ledger++ {
		if _, err := p.GetEvents(context.Background(), protocol.GetEventsRequest{StartLedger: ledger}); err != nil {
			t.Fatalf("GetEvents(%d) error = %v", ledger, err)
		}
	}

	if epA.callCount() != 6 || epB.callCount() != 0 {
		t.Errorf("sticky routing calls = (a=%d, b=%d), want (6, 0)", epA.callCount(), epB.callCount())
	}
}
