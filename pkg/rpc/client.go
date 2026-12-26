// Package rpc defines the narrow view of Soroban RPC that prism depends on,
// and an adapter over the Stellar SDK client that implements it.
//
// The Client interface exists so the streaming state machine can be tested
// without a network. Everything the streaming core does against RPC goes
// through this interface, which keeps the fake in internal/fakerpc small
// enough to reason about.
package rpc

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/creachadair/jrpc2"
	"github.com/stellar/go-stellar-sdk/clients/rpcclient"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
)

// DefaultURL is the public testnet endpoint, so prism works with no
// configuration. Mainnet and local networks are selected with --rpc-url or
// SOROBAN_RPC_URL.
const DefaultURL = "https://soroban-testnet.stellar.org"

// URLEnvVar is the environment variable consulted when --rpc-url is not given.
const URLEnvVar = "SOROBAN_RPC_URL"

// HeadersEnvVar is the environment variable consulted for custom HTTP headers
// attached to outgoing RPC requests. Entries may be separated by newlines or
// commas and use the same "Key: Value" format as --header.
const HeadersEnvVar = "PRISM_HEADERS"

// Client is the subset of Soroban RPC that prism uses.
//
// It is deliberately tiny: read methods, all taking a context. New
// stream sources should prefer composing these over widening the interface,
// because every method added here must also be faked in tests.
type Client interface {
	// GetEvents returns contract events matching the request. Either
	// StartLedger or Pagination.Cursor must be set, never both — the RPC
	// rejects requests carrying both.
	GetEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error)

	// GetEventsBatch returns contract events matching each request, combining
	// them into as few HTTP roundtrips as the server allows. Each entry's
	// StartLedger or Pagination.Cursor must be mutually exclusive; at least
	// one must be set.
	//
	// A failed entry aborts the batch: the responses gathered before the
	// failure are returned alongside the error, so a caller never has to
	// guess how far the batch got.
	GetEventsBatch(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error)

	// GetLedgers returns ledger metadata starting at the requested point.
	GetLedgers(ctx context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error)

	// GetTransaction returns a single transaction by hash.
	GetTransaction(ctx context.Context, req protocol.GetTransactionRequest) (protocol.GetTransactionResponse, error)

	// GetTransactions returns transactions matching the request.
	GetTransactions(ctx context.Context, req protocol.GetTransactionsRequest) (protocol.GetTransactionsResponse, error)

	// SimulateTransaction estimates resource usage and authorization for a
	// transaction envelope without submitting it.
	SimulateTransaction(ctx context.Context, req protocol.SimulateTransactionRequest) (protocol.SimulateTransactionResponse, error)

	// GetLatestLedger reports the head of the chain, which is how a stream
	// with no explicit start ledger works out where "now" is.
	GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error)
}

// ResolveURL picks a single RPC endpoint from, in order of precedence: an
// explicit flag value, the SOROBAN_RPC_URL environment variable, then
// DefaultURL.
//
// It is kept for callers that only support one endpoint; ResolveURLs is the
// form used by the CLI, where a failover pool may be configured.
func ResolveURL(flagValue string) string {
	return ResolveURLs([]string{flagValue})[0]
}

// ResolveURLs picks the RPC endpoints from, in order of precedence: explicit
// flag values, the SOROBAN_RPC_URL environment variable, then DefaultURL.
//
// Multiple endpoints may be configured by repeating --rpc-url, or by
// separating them with commas in SOROBAN_RPC_URL. Blank entries are ignored.
func ResolveURLs(flagValues []string) []string {
	urls := cleanURLs(flagValues)
	if len(urls) > 0 {
		expanded := expandSRVURLs(urls)
		if len(expanded) > 0 {
			return expanded
		}
		return urls
	}
	if env := strings.TrimSpace(os.Getenv(URLEnvVar)); env != "" {
		if urls := cleanURLs(strings.Split(env, ",")); len(urls) > 0 {
			expanded := expandSRVURLs(urls)
			if len(expanded) > 0 {
				return expanded
			}
			return urls
		}
	}
	return []string{DefaultURL}
}

// expandSRVURLs expands any srv:// or srv+http:// URLs in the list using
// ResolveSRV. Non-SRV URLs are passed through unchanged.
func expandSRVURLs(urls []string) []string {
	var result []string
	for _, u := range urls {
		u = strings.TrimSpace(u)
		if strings.HasPrefix(u, "srv+") {
			// srv+http:// or srv+https://
			rest := u[4:]
			// Determine scheme from the inner URL.
			scheme := "https"
			if strings.HasPrefix(rest, "http://") {
				scheme = "http"
			}
			// Extract domain from the inner URL.
			domain := rest
			if i := strings.Index(domain, "://"); i >= 0 {
				domain = domain[i+3:]
			}
			if i := strings.IndexAny(domain, "/?#"); i >= 0 {
				domain = domain[:i]
			}
			// Remove port if present.
			if i := strings.LastIndex(domain, ":"); i >= 0 {
				domain = domain[:i]
			}
			resolved, err := ResolveSRV(domain, scheme)
			if err != nil {
				// On failure, keep the original URL.
				result = append(result, u)
				continue
			}
			result = append(result, resolved...)
		} else if strings.HasPrefix(u, "srv://") {
			domain := u[6:]
			if i := strings.IndexAny(domain, "/?#"); i >= 0 {
				domain = domain[:i]
			}
			if i := strings.LastIndex(domain, ":"); i >= 0 {
				domain = domain[:i]
			}
			resolved, err := ResolveSRV(domain, "https")
			if err != nil {
				result = append(result, u)
				continue
			}
			result = append(result, resolved...)
		} else {
			result = append(result, u)
		}
	}
	return result
}

func cleanURLs(values []string) []string {
	urls := make([]string, 0, len(values))
	for _, value := range values {
		if url := strings.TrimSpace(value); url != "" {
			urls = append(urls, url)
		}
	}
	return urls
}

// SRVResolver is the function used to resolve SRV records. It is injectable
// for testing.
type SRVResolver func(service, proto, domain string) (string, []*net.SRV, error)

// DefaultSRVResolver uses net.LookupSRV.
var DefaultSRVResolver SRVResolver = func(service, proto, domain string) (string, []*net.SRV, error) {
	return net.LookupSRV(service, proto, domain)
}

// srvResolver is the resolver used by ResolveSRV. Tests can override it.
var srvResolver = DefaultSRVResolver

// ResolveSRV resolves the DNS SRV records for domain (the _rpc._tcp.<domain>
// records published by a clustered RPC deployment) and returns one URL
// per advertised node, ordered by priority and spread by weight (RFC 2782).
//
// The scheme parameter selects the URL scheme: "https" (default) or "http".
// It is how a fleet of prism instances can share a single hostname and still
// spread across the cluster behind it.
func ResolveSRV(domain string, scheme ...string) ([]string, error) {
	s := "https"
	if len(scheme) > 0 && scheme[0] != "" {
		s = scheme[0]
	}

	_, records, err := srvResolver("rpc", "tcp", domain)
	if err != nil {
		return nil, fmt.Errorf("srv lookup for %s: %w", domain, err)
	}

	// net.LookupSRV already returns records sorted by priority and
	// randomised by weight. We preserve that order.
	urls := make([]string, 0, len(records))
	for _, srv := range records {
		// SRV targets are absolute names, so they carry a trailing dot that
		// must be trimmed before the host is used in a URL.
		target := strings.TrimSuffix(srv.Target, ".")
		urls = append(urls, fmt.Sprintf("%s://%s:%d", s, target, srv.Port))
	}
	return urls, nil
}

// ResolveSRVWithResolver resolves SRV records using the given resolver.
func ResolveSRVWithResolver(resolver SRVResolver, domain string, scheme ...string) ([]string, error) {
	old := srvResolver
	srvResolver = resolver
	defer func() { srvResolver = old }()
	return ResolveSRV(domain, scheme...)
}

// SDKClient adapts the Stellar SDK's RPC client to the Client interface.
type SDKClient struct {
	url              string
	httpClient       *http.Client
	rateLimiter      *rateLimitTransport
	inner            *rpcclient.Client
	maxResponseBytes int64
}

// New returns a Client backed by the Stellar SDK, talking to url.
//
// The HTTP client carries a per-request timeout so a hung connection surfaces
// as a retryable error rather than stalling the stream indefinitely.
func New(url string, timeout time.Duration) *SDKClient {
	return NewWithTransport(url, timeout, nil)
}

// NewMulti returns a Pool managing failover across multiple RPC endpoints with
// the given per-request timeout.
func NewMulti(urls []string, timeout time.Duration, opts ...PoolOption) (*Pool, error) {
	allOpts := make([]PoolOption, 0, len(opts)+1)
	allOpts = append(allOpts, WithPoolClientFactory(func(u string) Client {
		return New(u, timeout)
	}))
	allOpts = append(allOpts, opts...)
	return NewPool(urls, allOpts...)
}

// NewWithTransport returns a Client backed by the Stellar SDK that sends every
// HTTP request through transport.
//
// A nil transport means http.DefaultTransport, so New and NewWithTransport
// behave identically when no transport is supplied. A *WireLogger is the
// intended use: it observes the exchange while remaining transparent to the
// streaming code and the SDK.
func NewWithTransport(url string, timeout time.Duration, transport http.RoundTripper) *SDKClient {
	return newWithTransport(url, timeout, transport, DefaultMaxRPCResponseBytes)
}

func newWithTransport(url string, timeout time.Duration, transport http.RoundTripper, maxResp int64) *SDKClient {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if maxResp == 0 {
		maxResp = DefaultMaxRPCResponseBytes
	}
	if transport == nil {
		transport = http.DefaultTransport
	}
	rl := &rateLimitTransport{base: &responseLimitTransport{base: transport, max: maxResp}, now: time.Now}
	httpClient := &http.Client{
		Timeout: timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: rl,
	}
	return &SDKClient{
		url:              url,
		httpClient:       httpClient,
		rateLimiter:      rl,
		inner:            rpcclient.NewClient(url, httpClient),
		maxResponseBytes: maxResp,
	}
}

type retryAfterContextKey struct{}

type retryAfterSlot struct {
	statusCode int
	status     string
	retryAfter time.Duration
}

func withRetryAfterSlot(ctx context.Context) (context.Context, *retryAfterSlot) {
	slot := &retryAfterSlot{}
	return context.WithValue(ctx, retryAfterContextKey{}, slot), slot
}

func (c *SDKClient) wrapRPCError(op string, err error, slot *retryAfterSlot) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", op, err)
	if slot != nil && slot.statusCode == http.StatusTooManyRequests {
		return &HTTPStatusError{
			StatusCode: slot.statusCode,
			Status:     slot.status,
			RetryAfter: slot.retryAfter,
			Err:        wrapped,
		}
	}
	if c.rateLimiter != nil {
		if recent, ok := c.rateLimiter.consumeRecent429(); ok {
			return &HTTPStatusError{
				StatusCode: recent.statusCode,
				Status:     recent.status,
				RetryAfter: recent.retryAfter,
				Err:        wrapped,
			}
		}
	}
	return wrapped
}

type rateLimitTransport struct {
	base http.RoundTripper
	now  func() time.Time

	mu     sync.Mutex
	last   retryAfterSlot
	lastAt time.Time
}

func (t *rateLimitTransport) consumeRecent429() (retryAfterSlot, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.last.statusCode != http.StatusTooManyRequests {
		return retryAfterSlot{}, false
	}
	if t.now().Sub(t.lastAt) > 5*time.Second {
		t.last = retryAfterSlot{}
		return retryAfterSlot{}, false
	}
	got := t.last
	t.last = retryAfterSlot{}
	return got, true
}

func (t *rateLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		recorded := retryAfterSlot{
			statusCode: resp.StatusCode,
			status:     resp.Status,
		}
		if delay, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), t.now()); ok {
			recorded.retryAfter = delay
		}
		if slot, ok := req.Context().Value(retryAfterContextKey{}).(*retryAfterSlot); ok && slot != nil {
			*slot = recorded
		}
		t.mu.Lock()
		t.last = recorded
		t.lastAt = t.now()
		t.mu.Unlock()
	}
	return resp, nil
}

// NewWithHeaders returns a Client backed by the Stellar SDK that attaches
// headers to every outgoing HTTP request.
func NewWithHeaders(url string, timeout time.Duration, headers http.Header) *SDKClient {
	return NewWithTransport(url, timeout, NewHeaderTransport(nil, headers))
}

// NewWithOptions returns a Client backed by the Stellar SDK configured with opts.
// It returns an error if any option is invalid, such as an unparseable or
// unsupported ProxyURL.
func NewWithOptions(url string, timeout time.Duration, opts ...NewClientOption) (*SDKClient, error) {
	applied, err := applyNewClientOptions(opts...)
	if err != nil {
		return nil, err
	}
	transport := NewHeaderTransport(applied.transport, applied.headers)
	maxResp := DefaultMaxRPCResponseBytes
	if applied.maxResponseSet {
		maxResp = applied.maxResponseBytes
	}
	c := newWithTransport(url, timeout, transport, maxResp)
	return c, nil
}

// GetEvents implements Client.
func (c *SDKClient) GetEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetEvents(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc getEvents", err, slot)
	}
	return resp, nil
}

type jsonRPCBatchRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type jsonRPCBatchError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type jsonRPCBatchResponse struct {
	JSONRPC string             `json:"jsonrpc"`
	ID      int                `json:"id"`
	Result  json.RawMessage    `json:"result"`
	Error   *jsonRPCBatchError `json:"error"`
}

// GetEventsBatch implements Client by sending a single JSON-RPC 2.0 batch POST
// containing all getEvents requests. If the server rejects batch payloads
// (e.g. HTTP 400/405/415 or a non-array response), it transparently falls back
// to sequential GetEvents calls while preserving partial-failure semantics.
func (c *SDKClient) GetEventsBatch(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	if len(reqs) == 1 {
		resp, err := c.inner.GetEvents(ctx, reqs[0])
		if err != nil {
			return nil, fmt.Errorf("rpc getEventsBatch: %w", err)
		}
		return []protocol.GetEventsResponse{resp}, nil
	}

	batch := make([]jsonRPCBatchRequest, len(reqs))
	for i, req := range reqs {
		batch[i] = jsonRPCBatchRequest{
			JSONRPC: "2.0",
			ID:      i + 1,
			Method:  "getEvents",
			Params:  req,
		}
	}

	payload, err := json.Marshal(batch)
	if err != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: encoding batch: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: building request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: %w", err)
	}
	body, readErr := c.readResponseBody(httpResp)
	closeErr := httpResp.Body.Close()
	if readErr != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: reading response: %w", errors.Join(readErr, closeErr))
	}
	if closeErr != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: closing response: %w", closeErr)
	}

	// Treat redirects as errors to avoid forwarding request bodies/credentials.
	if isRedirectStatus(httpResp.StatusCode) {
		loc := strings.TrimSpace(httpResp.Header.Get("Location"))
		if loc == "" {
			loc = "(no Location header)"
		}
		return nil, fmt.Errorf("rpc getEventsBatch: unexpected redirect %d to %s", httpResp.StatusCode, loc)
	}

	// Servers that do not implement JSON-RPC 2.0 batching commonly respond
	// with HTTP 400, 405, or 415. Fall back to sequential calls in those cases.
	if httpResp.StatusCode == http.StatusBadRequest ||
		httpResp.StatusCode == http.StatusMethodNotAllowed ||
		httpResp.StatusCode == http.StatusUnsupportedMediaType {
		return c.getEventsSequential(ctx, reqs)
	}
	if httpResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("rpc getEventsBatch: HTTP %d %s", httpResp.StatusCode, http.StatusText(httpResp.StatusCode))
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		// Non-array response (such as a single JSON-RPC error object rejecting
		// batch arrays): fall back to sequential requests.
		return c.getEventsSequential(ctx, reqs)
	}

	var batchResps []jsonRPCBatchResponse
	if err := json.Unmarshal(trimmed, &batchResps); err != nil {
		return nil, fmt.Errorf("rpc getEventsBatch: decoding response: %w", err)
	}

	byID := make(map[int]jsonRPCBatchResponse, len(batchResps))
	for _, r := range batchResps {
		byID[r.ID] = r
	}

	responses := make([]protocol.GetEventsResponse, 0, len(reqs))
	for i := range reqs {
		entry, ok := byID[i+1]
		if !ok {
			return responses, fmt.Errorf("rpc getEventsBatch: missing response for batch item %d", i)
		}
		if entry.Error != nil {
			return responses, fmt.Errorf("rpc getEventsBatch: %s (code %d)", entry.Error.Message, entry.Error.Code)
		}
		var parsed protocol.GetEventsResponse
		if err := json.Unmarshal(entry.Result, &parsed); err != nil {
			return responses, fmt.Errorf("rpc getEventsBatch: decoding item %d: %w", i, err)
		}
		responses = append(responses, parsed)
	}
	return responses, nil
}

func (c *SDKClient) getEventsSequential(ctx context.Context, reqs []protocol.GetEventsRequest) ([]protocol.GetEventsResponse, error) {
	responses := make([]protocol.GetEventsResponse, 0, len(reqs))
	for _, req := range reqs {
		resp, err := c.inner.GetEvents(ctx, req)
		if err != nil {
			// Hand back the responses gathered so far with the error. Dropping
			// them would force the caller to re-issue requests that already
			// succeeded; swallowing the error would report a truncated batch as
			// complete.
			return responses, fmt.Errorf("rpc getEventsBatch: %w", err)
		}
		responses = append(responses, resp)
	}
	return responses, nil
}

func isRedirectStatus(code int) bool {
	return code == http.StatusMultipleChoices ||
		code == http.StatusMovedPermanently ||
		code == http.StatusFound ||
		code == http.StatusSeeOther ||
		code == http.StatusNotModified ||
		code == http.StatusUseProxy ||
		code == http.StatusTemporaryRedirect ||
		code == http.StatusPermanentRedirect
}

func (c *SDKClient) readResponseBody(resp *http.Response) ([]byte, error) {
	reader := io.Reader(resp.Body)
	// If the server already decompressed (common with default transports),
	// resp.Uncompressed is true and we still cap bytes read.
	if !resp.Uncompressed && strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gr, err := gzip.NewReader(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("gzip decode: %w", err)
		}
		defer gr.Close()
		reader = gr
	}

	limit := c.maxResponseBytes
	if limit == 0 {
		limit = DefaultMaxRPCResponseBytes
	}
	if limit < 0 {
		return io.ReadAll(reader)
	}

	limited := io.LimitReader(reader, limit+1)
	body, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrResponseTooLarge, limit)
	}
	return body, nil
}

type responseLimitTransport struct {
	base http.RoundTripper
	max  int64
}

func (t *responseLimitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return nil, nil
	}
	if isRedirectStatus(resp.StatusCode) {
		loc := strings.TrimSpace(resp.Header.Get("Location"))
		if loc == "" {
			loc = "(no Location header)"
		}
		_ = resp.Body.Close()
		return nil, fmt.Errorf("rpc: unexpected redirect %d to %s (redirects are disabled)", resp.StatusCode, loc)
	}
	if resp.Body == nil {
		return resp, nil
	}
	limit := t.max
	if limit == 0 {
		limit = DefaultMaxRPCResponseBytes
	}
	if limit < 0 {
		return resp, nil
	}
	resp.Body = &limitedReadCloser{rc: resp.Body, r: io.LimitReader(resp.Body, limit+1), limit: limit}
	return resp, nil
}

type limitedReadCloser struct {
	rc    io.ReadCloser
	r     io.Reader
	limit int64
	n     int64
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	n, err := l.r.Read(p)
	l.n += int64(n)
	if l.n > l.limit {
		return n, fmt.Errorf("%w: limit %d bytes", ErrResponseTooLarge, l.limit)
	}
	return n, err
}

func (l *limitedReadCloser) Close() error { return l.rc.Close() }

// GetLedgers implements Client.
func (c *SDKClient) GetLedgers(ctx context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetLedgers(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc getLedgers", err, slot)
	}
	return resp, nil
}

// GetLedgerEntries returns the requested ledger entries.
//
// It is deliberately not part of Client: the streaming core only needs the
// core methods above, and keeping the interface small avoids forcing every
// test double to implement a method it never uses. Callers that need it, such
// as contract ABI resolution, assert for LedgerEntriesClient instead.
func (c *SDKClient) GetLedgerEntries(ctx context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetLedgerEntries(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc getLedgerEntries", err, slot)
	}
	return resp, nil
}

// LedgerEntriesClient is the optional capability used to resolve contract
// specs from on-chain WASM. SDKClient implements it.
type LedgerEntriesClient interface {
	GetLedgerEntries(ctx context.Context, req protocol.GetLedgerEntriesRequest) (protocol.GetLedgerEntriesResponse, error)
}

// GetTransaction implements Client.
func (c *SDKClient) GetTransaction(ctx context.Context, req protocol.GetTransactionRequest) (protocol.GetTransactionResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetTransaction(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc getTransaction", err, slot)
	}
	return resp, nil
}

// GetTransactions implements Client.
func (c *SDKClient) GetTransactions(ctx context.Context, req protocol.GetTransactionsRequest) (protocol.GetTransactionsResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetTransactions(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc getTransactions", err, slot)
	}
	return resp, nil
}

// SimulateTransaction implements Client.
func (c *SDKClient) SimulateTransaction(ctx context.Context, req protocol.SimulateTransactionRequest) (protocol.SimulateTransactionResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.SimulateTransaction(ctx, req)
	if err != nil {
		return resp, c.wrapRPCError("rpc simulateTransaction", err, slot)
	}
	return resp, nil
}

// GetLatestLedger implements Client.
func (c *SDKClient) GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetLatestLedger(ctx)
	if err != nil {
		return resp, c.wrapRPCError("rpc getLatestLedger", err, slot)
	}
	return resp, nil
}

// GetNetwork implements NetworkClient.
func (c *SDKClient) GetNetwork(ctx context.Context) (protocol.GetNetworkResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetNetwork(ctx)
	if err != nil {
		return resp, c.wrapRPCError("rpc getNetwork", err, slot)
	}
	return resp, nil
}

// GetVersionInfo implements VersionInfoClient.
func (c *SDKClient) GetVersionInfo(ctx context.Context) (protocol.GetVersionInfoResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetVersionInfo(ctx)
	if err != nil {
		return resp, c.wrapRPCError("rpc getVersionInfo", err, slot)
	}
	return resp, nil
}

// GetHealth implements HealthClient. It is intentionally not part of the
// streaming Client interface; only the health command needs it.
func (c *SDKClient) GetHealth(ctx context.Context) (protocol.GetHealthResponse, error) {
	ctx, slot := withRetryAfterSlot(ctx)
	resp, err := c.inner.GetHealth(ctx)
	if err != nil {
		return resp, c.wrapRPCError("rpc getHealth", err, slot)
	}
	return resp, nil
}

// Close releases the underlying HTTP resources.
func (c *SDKClient) Close() error {
	if err := c.inner.Close(); err != nil {
		return fmt.Errorf("rpc close: %w", err)
	}
	return nil
}

// DefaultMaxRPCResponseBytes bounds how much data we will read from an RPC
// response body. It prevents a buggy or malicious endpoint from exhausting
// memory.
const DefaultMaxRPCResponseBytes int64 = 64 << 20

// ErrResponseTooLarge is returned when an RPC response exceeds the configured
// maximum size.
var ErrResponseTooLarge = errors.New("rpc: response exceeds maximum size")

// NewClientOption configures optional behaviour of the SDK-backed client.
type NewClientOption struct {
	// ProxyURL, when set, routes RPC traffic through an HTTP, HTTPS or SOCKS5
	// proxy instead of dialling the endpoint directly.
	ProxyURL string

	// Headers, when non-empty, are attached to every outgoing RPC HTTP request.
	Headers http.Header

	// Transport, when set, overrides the base HTTP round tripper.
	Transport http.RoundTripper

	// MaxResponseBytes caps the response body size read from RPC endpoints.
	// Zero uses DefaultMaxRPCResponseBytes. Negative disables the cap.
	MaxResponseBytes int64
}

// newClientOptions collects options for SDK client creation.
type newClientOptions struct {
	transport        http.RoundTripper
	headers          http.Header
	maxResponseBytes int64
	maxResponseSet   bool
}

// applyNewClientOptions resolves opts into the concrete transport settings
// used to build the client. Invalid options (such as a malformed or unsupported
// ProxyURL) fail loudly rather than silently falling back to a direct
// connection.
func applyNewClientOptions(opts ...NewClientOption) (newClientOptions, error) {
	applied := newClientOptions{}
	for _, opt := range opts {
		if opt.Transport != nil {
			applied.transport = opt.Transport
		}
		if opt.ProxyURL != "" {
			transport, err := proxyURLToTransport(opt.ProxyURL)
			if err != nil {
				return newClientOptions{}, err
			}
			applied.transport = transport
		}
		if len(opt.Headers) > 0 {
			if applied.headers == nil {
				applied.headers = make(http.Header, len(opt.Headers))
			}
			mergeHeaders(applied.headers, opt.Headers)
		}
		if opt.MaxResponseBytes != 0 {
			applied.maxResponseBytes = opt.MaxResponseBytes
			applied.maxResponseSet = true
		}
	}
	return applied, nil
}

// ParseHeaders parses "Key: Value" header strings into an http.Header.
// Blank entries are ignored. Header names and values are validated to reject
// malformed syntax and control characters.
func ParseHeaders(raw []string) (http.Header, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	parsed := make(http.Header, len(raw))
	for _, entry := range raw {
		if strings.TrimSpace(entry) == "" {
			continue
		}
		key, val, err := parseHeader(entry)
		if err != nil {
			return nil, err
		}
		parsed.Add(key, val)
	}
	if len(parsed) == 0 {
		return nil, nil
	}
	return parsed, nil
}

// ResolveHeaders resolves custom HTTP headers from explicit CLI flag values
// and the PRISM_HEADERS environment variable. When both define the same header
// name, the explicit flag value overrides the environment value.
func ResolveHeaders(flagValues []string) (http.Header, error) {
	var envHeaders http.Header
	if env := strings.TrimSpace(os.Getenv(HeadersEnvVar)); env != "" {
		var err error
		envHeaders, err = ParseHeaders(splitEnvHeaders(env))
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", HeadersEnvVar, err)
		}
	}

	flagHeaders, err := ParseHeaders(flagValues)
	if err != nil {
		return nil, err
	}

	if len(envHeaders) == 0 {
		return flagHeaders, nil
	}
	if len(flagHeaders) == 0 {
		return envHeaders, nil
	}

	merged := envHeaders.Clone()
	mergeHeaders(merged, flagHeaders)
	return merged, nil
}

// NewHeaderTransport wraps base so every outgoing HTTP request carries headers.
// When headers is empty, base is returned unchanged.
func NewHeaderTransport(base http.RoundTripper, headers http.Header) http.RoundTripper {
	cloned := cloneCleanHeaders(headers)
	if len(cloned) == 0 {
		return base
	}
	return &headerTransport{
		base:    base,
		headers: cloned,
	}
}

type headerTransport struct {
	base    http.RoundTripper
	headers http.Header
}

// RoundTrip implements http.RoundTripper, cloning req before attaching custom
// headers so the caller's request is never mutated.
func (t *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("rpc: nil request")
	}
	cloned := req.Clone(req.Context())
	if cloned.Header == nil {
		cloned.Header = make(http.Header, len(t.headers))
	}
	// Never attach custom/auth headers to cross-host or https->http redirects.
	if req.Response != nil && !sameOrigin(req.Response.Request.URL, req.URL) {
		// leave headers untouched
	} else {
		mergeHeaders(cloned.Header, t.headers)
	}

	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(cloned)
}

func sameOrigin(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	return strings.EqualFold(a.Scheme, b.Scheme) && strings.EqualFold(a.Host, b.Host)
}

func mergeHeaders(dst, src http.Header) {
	for key, values := range src {
		if len(values) == 0 {
			continue
		}
		dst[http.CanonicalHeaderKey(key)] = slices.Clone(values)
	}
}

func cloneCleanHeaders(src http.Header) http.Header {
	if len(src) == 0 {
		return nil
	}
	dst := make(http.Header, len(src))
	mergeHeaders(dst, src)
	if len(dst) == 0 {
		return nil
	}
	return dst
}

func parseHeader(raw string) (string, string, error) {
	key, val, ok := strings.Cut(raw, ":")
	if !ok {
		return "", "", fmt.Errorf("invalid header %q: expected Key: Value", raw)
	}
	key = strings.TrimSpace(key)
	if !isValidHeaderName(key) {
		return "", "", fmt.Errorf("invalid header name %q", key)
	}
	val = strings.TrimSpace(val)
	if !isValidHeaderValue(val) {
		return "", "", fmt.Errorf("invalid header value for %q", key)
	}
	return http.CanonicalHeaderKey(key), val, nil
}

// splitEnvHeaders splits PRISM_HEADERS on newlines and on commas that precede a
// new "Key: Value" entry, preserving commas inside header values such as Accept
// or Date.
func splitEnvHeaders(env string) []string {
	var out []string
	for _, line := range strings.Split(env, "\n") {
		line = strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		if line == "" {
			continue
		}
		out = append(out, splitCommaHeaders(line)...)
	}
	return out
}

func splitCommaHeaders(line string) []string {
	var out []string
	start := 0
	for i := 0; i < len(line); i++ {
		if line[i] != ',' {
			continue
		}
		rest := strings.TrimSpace(line[i+1:])
		if rest == "" {
			if seg := strings.TrimSpace(line[start:i]); seg != "" {
				out = append(out, seg)
			}
			return out
		}
		if name, _, hasColon := strings.Cut(rest, ":"); hasColon && isValidHeaderName(strings.TrimSpace(name)) {
			if seg := strings.TrimSpace(line[start:i]); seg != "" {
				out = append(out, seg)
			}
			start = i + 1
		}
	}
	if seg := strings.TrimSpace(line[start:]); seg != "" {
		out = append(out, seg)
	}
	return out
}

func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		if !isTokenChar(name[i]) {
			return false
		}
	}
	return true
}

func isTokenChar(c byte) bool {
	if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
		return true
	}
	switch c {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	default:
		return false
	}
}

func isValidHeaderValue(val string) bool {
	for i := 0; i < len(val); i++ {
		b := val[i]
		if b != '\t' && (b < 0x20 || b == 0x7f) {
			return false
		}
	}
	return true
}

// cloneDefaultTransport clones http.DefaultTransport so callers that customise
// a single field (such as Proxy) keep the default dialer, keep-alive, HTTP/2,
// TLS handshake, and idle connection settings.
func cloneDefaultTransport() *http.Transport {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
		return dt.Clone()
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// redactRawURL strips any embedded credentials from a raw URL string that
// failed url.Parse, so error messages never leak passwords.
func redactRawURL(raw string) string {
	schemeIdx := strings.Index(raw, "://")
	if schemeIdx < 0 {
		return raw
	}
	rest := raw[schemeIdx+3:]
	atIdx := strings.IndexByte(rest, '@')
	if atIdx < 0 {
		return raw
	}
	slashIdx := strings.IndexAny(rest, "/?#")
	if slashIdx >= 0 && slashIdx < atIdx {
		return raw
	}
	userinfo := rest[:atIdx]
	if user, _, hasPass := strings.Cut(userinfo, ":"); hasPass {
		return raw[:schemeIdx+3] + user + ":xxxxx@" + rest[atIdx+1:]
	}
	return raw
}

// proxyURLToTransport converts a proxy URL into the transport that uses it.
// net/http speaks HTTP, HTTPS and SOCKS5 proxies natively, so the proxy only
// has to be handed to the transport rather than reimplemented.
func proxyURLToTransport(raw string) (http.RoundTripper, error) {
	u, err := url.Parse(raw)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, fmt.Errorf("invalid proxy URL %q: %w", redactRawURL(raw), urlErr.Err)
		}
		return nil, fmt.Errorf("invalid proxy URL %q: %w", redactRawURL(raw), err)
	}
	switch u.Scheme {
	case "http", "https", "socks5":
		if u.Host == "" {
			return nil, fmt.Errorf("proxy URL %q has no host", u.Redacted())
		}
		transport := cloneDefaultTransport()
		transport.Proxy = http.ProxyURL(u)
		return transport, nil
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q in %q, use http, https, or socks5", u.Scheme, u.Redacted())
	}
}

// PermanentError marks a failure that retrying cannot fix, such as a
// malformed filter or a cursor outside the server's retention window.
//
// The streaming loop retries anything not marked permanent, so misclassifying
// a permanent error merely wastes backoff attempts, while misclassifying a
// transient one aborts a stream that would have recovered. When in doubt,
// leave it transient.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err so the streaming loop stops rather than retrying.
func Permanent(err error) error { return &PermanentError{Err: err} }

// HTTPStatusError represents a non-2xx HTTP response returned by an RPC
// endpoint. It carries the numeric status code so callers can classify
// transient server errors (429, 502, 503, 504) without substring matching,
// and an optional RetryAfter duration parsed from the Retry-After header.
type HTTPStatusError struct {
	StatusCode int
	Status     string
	RetryAfter time.Duration
	Err        error
}

func (e *HTTPStatusError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Status != "" {
		return fmt.Sprintf("unexpected HTTP status %s", e.Status)
	}
	return fmt.Sprintf("unexpected HTTP status %d", e.StatusCode)
}

func (e *HTTPStatusError) Unwrap() error { return e.Err }

// HTTPStatusCode returns the numeric HTTP status code.
func (e *HTTPStatusError) HTTPStatusCode() int { return e.StatusCode }

// RetryAfterDuration returns the server-requested retry delay, if any.
func (e *HTTPStatusError) RetryAfterDuration() time.Duration { return e.RetryAfter }

// ParseRetryAfter parses an HTTP Retry-After header value in either integer
// delay-seconds or HTTP-date form relative to now.
func ParseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, false
	}
	if secs, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		if secs < 0 {
			return 0, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		d := t.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}

// RetryAfter extracts a positive Retry-After duration from err if present.
func RetryAfter(err error) (time.Duration, bool) {
	var rlErr interface{ RetryAfterDuration() time.Duration }
	if errors.As(err, &rlErr) {
		if d := rlErr.RetryAfterDuration(); d > 0 {
			return d, true
		}
	}
	return 0, false
}

// IsPermanent reports whether err should abort the stream instead of being
// retried.
//
// In addition to explicitly wrapped PermanentError values, standard JSON-RPC
// client errors (invalid params, invalid request, method not found, parse
// error) are permanent: retrying the same request cannot succeed.
func IsPermanent(err error) bool {
	var p *PermanentError
	if errors.As(err, &p) {
		return true
	}
	var rpcErr *jrpc2.Error
	if errors.As(err, &rpcErr) {
		switch rpcErr.Code {
		case jrpc2.ParseError, jrpc2.InvalidRequest, jrpc2.MethodNotFound, jrpc2.InvalidParams:
			return true
		}
	}
	return false
}

// IsRetryable reports whether err looks like a transient condition worth
// retrying: a dropped connection, a per-request timeout, or a server-side
// hiccup.
//
// Typed errors are inspected first:
//   - context.Canceled is never retryable (the caller asked to stop).
//   - Permanent errors and JSON-RPC client errors (e.g. InvalidParams) are
//     never retryable, regardless of numbers or words in their message.
//   - JSON-RPC InternalError, SystemError, and server-side DeadlineExceeded
//     are retryable.
//   - HTTP status errors (408, 429, 500, 502, 503, 504) are retryable.
//   - Network errors, including http.Client per-request timeouts (net.Error
//     with Timeout() == true, even when wrapping context.DeadlineExceeded),
//     and io.EOF / io.ErrUnexpectedEOF are retryable.
//
// Callers should check their own stream context (ctx.Err() != nil) to
// distinguish a caller deadline from a per-request timeout.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if IsPermanent(err) {
		return false
	}

	// Inspect typed JSON-RPC errors directly so arbitrary server messages
	// (such as ledger numbers containing "429" or "502") are never misread.
	var rpcErr *jrpc2.Error
	if errors.As(err, &rpcErr) {
		switch rpcErr.Code {
		case jrpc2.InternalError:
			// jrpc2's HTTP channel wraps non-200 HTTP responses as
			// InternalError with message "unexpected HTTP status <code> ...".
			// Classify those by their actual HTTP status code rather than
			// retrying 400/401/403/404 client errors.
			if code, ok := parseUnexpectedHTTPStatus(rpcErr.Message); ok {
				return isRetryableHTTPStatus(code)
			}
			return true
		case jrpc2.SystemError, jrpc2.DeadlineExceeded:
			return true
		default:
			return false
		}
	}

	// Inspect typed HTTP status errors from transports.
	var statusErr interface{ HTTPStatusCode() int }
	if errors.As(err, &statusErr) {
		return isRetryableHTTPStatus(statusErr.HTTPStatusCode())
	}

	// Per-request http.Client timeouts arrive as *url.Error wrapping
	// context.DeadlineExceeded with Timeout() == true. Check *url.Error before
	// bare context.DeadlineExceeded (which also implements net.Error in the
	// standard library).
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Timeout() {
			return true
		}
		return isRetryableURLCause(urlErr.Err)
	}

	// A bare context.DeadlineExceeded (not coming from an http.Client /
	// *url.Error per-request timeout) indicates the caller's deadline expired.
	if errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	// Network-level failures (*net.OpError, *net.DNSError, etc.) are retryable.
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}

	// Last-resort fallback for opaque string errors (for example jhttp's
	// "unexpected HTTP status 502 Bad Gateway"). Status codes are anchored so
	// unrelated numbers like ledger sequence 15024290 never match.
	msg := strings.ToLower(err.Error())
	for _, frag := range []string{
		"connection refused",
		"connection reset",
		"broken pipe",
		"unexpected eof",
		"client.timeout",
		"i/o timeout",
		"timed out",
		"temporary failure",
		"no such host",
		"server error",
		"bad gateway",
		"service unavailable",
		"gateway timeout",
		"too many requests",
		"status 408",
		"status 429",
		"status 500",
		"status 502",
		"status 503",
		"status 504",
		"http 408",
		"http 429",
		"http 500",
		"http 502",
		"http 503",
		"http 504",
		"429 too many requests",
		"500 internal server error",
		"502 bad gateway",
		"503 service unavailable",
		"504 gateway timeout",
	} {
		if strings.Contains(msg, frag) {
			return true
		}
	}
	return false
}

func isRetryableHTTPStatus(code int) bool {
	switch code {
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

// parseUnexpectedHTTPStatus extracts the 3-digit status code from jhttp's
// "unexpected HTTP status <code> ..." error message.
func parseUnexpectedHTTPStatus(msg string) (int, bool) {
	const prefix = "unexpected HTTP status "
	rest, ok := strings.CutPrefix(msg, prefix)
	if !ok || len(rest) < 3 {
		return 0, false
	}
	code := 0
	for i := 0; i < 3; i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return 0, false
		}
		code = code*10 + int(rest[i]-'0')
	}
	if len(rest) > 3 && rest[3] != ' ' {
		return 0, false
	}
	return code, true
}

func isRetryableURLCause(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout()
	}
	return false
}
