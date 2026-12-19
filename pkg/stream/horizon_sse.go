package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stellar/go-stellar-sdk/toid"
)

// DefaultHorizonSSEPageLimit is the page size requested for Horizon SSE streams.
const DefaultHorizonSSEPageLimit = 50

// HorizonSSEQuery describes which Horizon SSE events to stream.
type HorizonSSEQuery struct {
	// HorizonURL is the Horizon server URL to connect to.
	HorizonURL string
	// EventTypes specifies which event types to subscribe to.
	// Supported: "payment", "operation", "fee_bump"
	EventTypes []string
	// StartLedger is where a fresh stream begins. Zero means start from the
	// server's newest ledger.
	StartLedger uint32
	// PageLimit is the page size to request per fetch cycle.
	PageLimit uint
	// ReconnectAfter specifies how long to wait before reconnecting after a
	// connection loss. Defaults to 30 seconds.
	ReconnectAfter time.Duration
}

// HorizonSSESource is a push-based event source using Horizon Server-Sent Events.
// This provides a secondary stream of classic Stellar transactions and operations
// via Horizon's SSE endpoint, complementing the Soroban RPC event streams.
type HorizonSSESource struct {
	client       *http.Client
	horizonURL   string
	eventTypes   []string
	startLedger  uint32
	pageLimit    uint
	reconnect    time.Duration
	lastSequence uint32
}

// NewHorizonSSESource returns a Source over the given Horizon URL.
func NewHorizonSSESource(client *http.Client, q HorizonSSEQuery) *HorizonSSESource {
	if client == nil {
		client = http.DefaultClient
	}
	if q.PageLimit == 0 {
		q.PageLimit = DefaultHorizonSSEPageLimit
	}
	if q.ReconnectAfter == 0 {
		q.ReconnectAfter = 30 * time.Second
	}

	return &HorizonSSESource{
		client:      client,
		horizonURL:  strings.TrimRight(q.HorizonURL, "/"),
		eventTypes:  q.EventTypes,
		startLedger: q.StartLedger,
		pageLimit:   q.PageLimit,
		reconnect:   q.ReconnectAfter,
	}
}

// Name implements Source.
func (s *HorizonSSESource) Name() string { return "horizon-sse" }

// Rewind implements Rewinder, repositioning a fresh fetch at ledger.
func (s *HorizonSSESource) Rewind(ledger uint32) {
	s.startLedger = ledger
	s.lastSequence = ledger
}

// CursorLedger implements Source by parsing the Horizon SSE cursor format.
func (s *HorizonSSESource) CursorLedger(cursor string) (uint32, bool) {
	if cursor == "" {
		return 0, false
	}
	// Horizon SSE cursors are in the format "ledger-sequence" or just a ledger sequence
	parts := strings.Split(cursor, "-")
	ledger, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return 0, false
	}
	return uint32(ledger), true
}

// Fetch implements Source - for Horizon SSE, this initiates the SSE connection
// and returns the initial batch of events.
func (s *HorizonSSESource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	endpoint := s.horizonURL + "/events"

	params := url.Values{}
	if cursor != "" {
		params.Set("cursor", cursor)
	} else if s.startLedger > 0 {
		params.Set("start_ledger", fmt.Sprintf("%d", s.startLedger))
	}
	if s.pageLimit > 0 {
		params.Set("limit", fmt.Sprintf("%d", s.pageLimit))
	}
	for _, et := range s.eventTypes {
		params.Add("types", et)
	}

	fullURL := endpoint
	if len(params) > 0 {
		fullURL += "?" + params.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return Batch{}, fmt.Errorf("creating SSE request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := s.client.Do(req)
	if err != nil {
		return Batch{}, fmt.Errorf("SSE connection error: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return Batch{}, fmt.Errorf("SSE server returned status %d", resp.StatusCode)
	}

	batch := Batch{
		Records: make([]Record, 0),
		Latest:  s.startLedger,
		Oldest:  s.startLedger,
		Full:    false,
	}

	decoder := NewSSEDecoder(resp.Body)
	for uint(len(batch.Records)) < s.pageLimit {
		event, readErr := decoder.Read()
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			break
		}

		record := parseHorizonSSEEvent(event)
		if record != nil {
			batch.Records = append(batch.Records, *record)
			batch.NextCursor = event.ID
			if record.Sequence > s.lastSequence {
				s.lastSequence = record.Sequence
			}
		}
	}

	sort.Slice(batch.Records, func(i, j int) bool {
		return batch.Records[i].ID < batch.Records[j].ID
	})

	return batch, nil
}

// SSEEvent represents a single Server-Sent Event.
type SSEEvent struct {
	ID    string
	Data  string
	Event string
	Retry *int
}

// SSEDecoder reads Server-Sent Events from an io.ReadCloser.
type SSEDecoder struct {
	reader io.ReadCloser
	buffer []byte
	eof    bool
}

// NewSSEDecoder creates a new SSE decoder from an io.ReadCloser.
func NewSSEDecoder(r io.ReadCloser) *SSEDecoder {
	return &SSEDecoder{reader: r}
}

// Read reads the next SSE event from the stream.
func (d *SSEDecoder) Read() (*SSEEvent, error) {
	for {
		if idx := strings.Index(string(d.buffer), "\n\n"); idx >= 0 {
			eventBuf := string(d.buffer[:idx])
			d.buffer = d.buffer[idx+2:]
			if event, ok := d.parseEvent(eventBuf); ok {
				return event, nil
			}
			continue
		}
		if d.eof {
			if len(d.buffer) == 0 {
				return nil, io.EOF
			}
			event, ok := d.parseEvent(string(d.buffer))
			d.buffer = nil
			if ok {
				return event, nil
			}
			return nil, io.EOF
		}

		b := make([]byte, 4096)
		n, err := d.reader.Read(b)
		if n > 0 {
			d.buffer = append(d.buffer, b[:n]...)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				d.eof = true
				continue
			}
			return nil, err
		}
	}
}

func (d *SSEDecoder) parseEvent(buf string) (*SSEEvent, bool) {
	event := &SSEEvent{}
	lines := strings.Split(buf, "\n")
	var dataLines []string

	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		key := strings.TrimSpace(parts[0])
		var val string
		if len(parts) == 2 {
			val = strings.TrimSpace(parts[1])
		}

		switch key {
		case "id":
			event.ID = val
		case "event":
			event.Event = val
		case "data":
			dataLines = append(dataLines, val)
		case "retry":
			if n, err := strconv.Atoi(val); err == nil {
				event.Retry = &n
			}
		}
	}

	event.Data = strings.Join(dataLines, "\n")
	if event.ID == "" && event.Data == "" {
		return nil, false
	}
	return event, true
}

func parseHorizonSSEEvent(event *SSEEvent) *Record {
	if event.ID == "" && event.Data == "" {
		return nil
	}

	var evt map[string]interface{}
	if err := json.Unmarshal([]byte(event.Data), &evt); err != nil {
		return nil
	}

	var recordID64 uint64
	if id, ok := evt["id"].(float64); ok {
		recordID64 = uint64(id)
	} else if idStr, ok := evt["id"].(string); ok {
		if n, err := strconv.ParseUint(idStr, 10, 64); err == nil {
			recordID64 = n
		}
	}

	var ledgerSeq uint64
	if lp, ok := evt["ledger_sequence"].(float64); ok {
		ledgerSeq = uint64(lp)
	} else if lp, ok := evt["lp"].(float64); ok {
		ledgerSeq = uint64(lp)
	} else if lpStr, ok := evt["lp"].(string); ok {
		if n, err := strconv.ParseUint(lpStr, 10, 64); err == nil {
			ledgerSeq = n
		}
	}

	var txHash string
	if tx, ok := evt["transaction_hash"].(string); ok {
		txHash = tx
	} else if tx, ok := evt["tx"].(string); ok {
		txHash = tx
	}

	var closed time.Time
	if createdAt, ok := evt["created_at"].(string); ok {
		if t, err := time.Parse(time.RFC3339, createdAt); err == nil {
			closed = t.UTC()
		}
	} else if tc, ok := evt["tc"].(float64); ok && tc > 0 {
		closed = time.Unix(int64(tc), 0).UTC()
	}

	id := event.ID
	if id == "" {
		id = fmt.Sprintf("%010d-%010d", ledgerSeq, recordID64)
	}

	return &Record{
		ID:       id,
		Sequence: uint32(ledgerSeq),
		Time:     closed,
		Kind:     KindTransaction,
		Transaction: &Transaction{
			Hash: txHash,
		},
	}
}

// DefaultHorizonStreamPageLimit is the page size requested from Horizon's
// operations SSE endpoint.
const DefaultHorizonStreamPageLimit = 50

const (
	defaultHorizonReconnectInitial = 500 * time.Millisecond
	defaultHorizonReconnectMax     = 30 * time.Second
)

// HorizonStreamQuery describes a Horizon /operations SSE stream.
type HorizonStreamQuery struct {
	// HorizonURL is the Horizon base URL, for example https://horizon.stellar.org.
	HorizonURL string
	// Endpoint is the SSE resource, "operations" by default. "payments" is also
	// useful when only classic payments are wanted.
	Endpoint string
	// Types restricts the stream to these operation types (payment,
	// create_account, invoke_host_function, ...). Empty means all types.
	Types []string
	// SourceAccounts restricts the stream to these operation source accounts.
	SourceAccounts []string
	// StartCursor resumes from a Horizon paging token. Empty means use
	// StartLedger, and if that is zero too, cursor=now.
	StartCursor string
	// StartLedger starts at the first operation of this ledger when no cursor
	// is supplied.
	StartLedger uint32
	// PageLimit is how many operations to return per Fetch.
	PageLimit uint
	// Follow keeps the HTTP connection open across Fetch calls and asks the
	// tailer to call Fetch again immediately after a non-empty batch.
	Follow bool
	// IncludeFailed asks Horizon to include failed transactions.
	IncludeFailed bool
	// InitialBackoff and MaxBackoff bound reconnect delays.
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	// MaxRetries bounds consecutive reconnects without a delivered record.
	// Zero means retry indefinitely.
	MaxRetries int
}

// HorizonStreamSource is a push-style Source backed by Horizon's operations
// SSE endpoint. It maintains one long-lived HTTP response across Fetch calls,
// parses each SSE frame into a canonical operation Record, and reconnects with
// exponential backoff while preserving the Last-Event-ID cursor.
type HorizonStreamSource struct {
	client *http.Client
	query  HorizonStreamQuery

	mu          sync.Mutex
	conn        io.ReadCloser
	decoder     *SSEDecoder
	lastEventID string
	startCursor string
	backoff     time.Duration
	retries     int
	closed      bool
}

// NewHorizonStreamSource returns a Source over Horizon's SSE endpoint.
func NewHorizonStreamSource(client *http.Client, q HorizonStreamQuery) *HorizonStreamSource {
	if client == nil {
		client = http.DefaultClient
	}
	if q.Endpoint == "" {
		q.Endpoint = "operations"
	}
	if q.PageLimit == 0 {
		q.PageLimit = DefaultHorizonStreamPageLimit
	}
	if q.InitialBackoff <= 0 {
		q.InitialBackoff = defaultHorizonReconnectInitial
	}
	if q.MaxBackoff <= 0 {
		q.MaxBackoff = defaultHorizonReconnectMax
	}
	if q.MaxBackoff < q.InitialBackoff {
		q.MaxBackoff = q.InitialBackoff
	}
	startCursor := strings.TrimSpace(q.StartCursor)
	if startCursor == "" && q.StartLedger > 0 {
		startCursor = strconv.FormatInt(toid.New(int32(q.StartLedger), 0, 0).ToInt64(), 10) //nolint:gosec // ledger sequences fit int32 in TOIDs
	}
	return &HorizonStreamSource{
		client:      client,
		query:       q,
		startCursor: startCursor,
		backoff:     q.InitialBackoff,
	}
}

// Name implements Source.
func (s *HorizonStreamSource) Name() string { return "horizon" }

// Rewind implements Rewinder. Horizon cursors are SEP-35 total-order IDs, so
// the first operation of ledger is used as the new start position.
func (s *HorizonStreamSource) Rewind(ledger uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startCursor = strconv.FormatInt(toid.New(int32(ledger), 0, 0).ToInt64(), 10) //nolint:gosec // ledger sequences fit int32 in TOIDs
	s.lastEventID = ""
	s.closeConnLocked()
}

// CursorLedger implements Source. Horizon paging tokens are TOIDs, so the
// ledger is recovered from the high 32 bits. The "now" cursor is not a
// position and reports false.
func (s *HorizonStreamSource) CursorLedger(cursor string) (uint32, bool) {
	if strings.EqualFold(strings.TrimSpace(cursor), "now") {
		return 0, false
	}
	if first, _, ok := strings.Cut(cursor, "-"); ok {
		if n, err := strconv.ParseInt(first, 10, 64); err == nil && n > 0 {
			if n <= 0xffffffff {
				return uint32(n), true //nolint:gosec // bounded by the check above
			}
			if ledger := toid.Parse(n).LedgerSequence; ledger > 0 {
				return uint32(ledger), true //nolint:gosec // TOID ledgers are non-negative
			}
		}
	}
	if ledger, ok := transactionCursorLedger(cursor); ok {
		return ledger, true
	}
	return 0, false
}

// Close releases the SSE connection. Fetch returns an error after Close.
func (s *HorizonStreamSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.closeConnLocked()
	return nil
}

// Fetch implements Source. It reads SSE frames until a page is full, the
// connection drops, or ctx is cancelled. A dropped connection is re-established
// with exponential backoff; Last-Event-ID carries the last delivered cursor.
func (s *HorizonStreamSource) Fetch(ctx context.Context, cursor string) (Batch, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Batch{}, fmt.Errorf("horizon stream: source is closed")
	}
	if cursor != "" && cursor != s.lastEventID {
		// The caller is resuming from a position this connection has not
		// reached yet (for example a durable cursor). Reconnect from it.
		s.startCursor = cursor
		s.lastEventID = cursor
		s.closeConnLocked()
	}
	s.mu.Unlock()

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}

		s.mu.Lock()
		if s.conn == nil {
			if err := s.connectLocked(ctx); err != nil {
				lastErr = err
				s.mu.Unlock()
				if !s.waitReconnect(ctx) {
					return Batch{}, reconnectError(ctx, lastErr)
				}
				continue
			}
		}
		decoder := s.decoder
		s.mu.Unlock()

		records, err := s.readBatch(ctx, decoder)
		if err == nil {
			s.mu.Lock()
			s.retries = 0
			s.backoff = s.query.InitialBackoff
			s.mu.Unlock()
			return s.makeBatch(records), nil
		}
		lastErr = err

		s.mu.Lock()
		s.closeConnLocked()
		s.mu.Unlock()

		if ctx.Err() != nil {
			return Batch{}, ctx.Err()
		}
		if len(records) > 0 {
			// Deliver what was read before the drop. The next Fetch resumes
			// from Last-Event-ID and reconnects.
			s.mu.Lock()
			s.retries = 0
			s.backoff = s.query.InitialBackoff
			s.mu.Unlock()
			return s.makeBatch(records), nil
		}
		if !s.waitReconnect(ctx) {
			return Batch{}, reconnectError(ctx, lastErr)
		}
	}
}

func reconnectError(ctx context.Context, lastErr error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("connection lost")
	}
	return fmt.Errorf("horizon stream: reconnecting: %w", lastErr)
}

func (s *HorizonStreamSource) waitReconnect(ctx context.Context) bool {
	s.mu.Lock()
	if s.query.MaxRetries > 0 && s.retries >= s.query.MaxRetries {
		s.mu.Unlock()
		return false
	}
	delay := s.backoff
	if delay <= 0 {
		delay = s.query.InitialBackoff
	}
	s.retries++
	next := delay * 2
	if next > s.query.MaxBackoff {
		next = s.query.MaxBackoff
	}
	s.backoff = next
	s.mu.Unlock()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *HorizonStreamSource) connectLocked(ctx context.Context) error {
	base := strings.TrimRight(strings.TrimSpace(s.query.HorizonURL), "/")
	if base == "" {
		return fmt.Errorf("horizon stream: Horizon URL is empty")
	}
	endpoint := strings.TrimPrefix(strings.TrimSpace(s.query.Endpoint), "/")
	if endpoint == "" {
		endpoint = "operations"
	}

	effective := s.lastEventID
	if effective == "" {
		effective = s.startCursor
	}
	if effective == "" {
		effective = "now"
	}

	params := url.Values{}
	params.Set("cursor", effective)
	params.Set("order", "asc")
	params.Set("limit", strconv.FormatUint(uint64(s.query.PageLimit), 10))
	if s.query.IncludeFailed {
		params.Set("include_failed", "true")
	}
	for _, operationType := range s.query.Types {
		if operationType = strings.TrimSpace(operationType); operationType != "" {
			params.Add("type", operationType)
		}
	}

	target := base + "/" + endpoint + "?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("horizon stream: creating request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	if effective != "" && effective != "now" {
		req.Header.Set("Last-Event-ID", effective)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("horizon stream: connecting: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return fmt.Errorf("horizon stream: Horizon returned HTTP %d", resp.StatusCode)
	}
	s.conn = resp.Body
	s.decoder = NewSSEDecoder(resp.Body)
	return nil
}

func (s *HorizonStreamSource) closeConnLocked() {
	if s.conn != nil {
		_ = s.conn.Close()
		s.conn = nil
	}
	s.decoder = nil
}

func (s *HorizonStreamSource) readBatch(ctx context.Context, decoder *SSEDecoder) ([]Record, error) {
	if decoder == nil {
		return nil, fmt.Errorf("horizon stream: no active connection")
	}
	records := make([]Record, 0, s.query.PageLimit)
	for uint(len(records)) < s.query.PageLimit {
		if err := ctx.Err(); err != nil {
			return records, err
		}
		event, err := decoder.Read()
		if err != nil {
			return records, err
		}
		record, cursor := parseHorizonOperationEvent(event, s.query)
		if record == nil {
			continue
		}
		if cursor != "" {
			s.mu.Lock()
			s.lastEventID = cursor
			s.mu.Unlock()
		}
		records = append(records, *record)
	}
	return records, nil
}

func (s *HorizonStreamSource) makeBatch(records []Record) Batch {
	batch := Batch{
		Records: records,
		Latest:  s.latestLedger(records),
		Full:    s.query.Follow && len(records) > 0,
	}
	s.mu.Lock()
	batch.NextCursor = s.lastEventID
	s.mu.Unlock()
	return batch
}

func (s *HorizonStreamSource) latestLedger(records []Record) uint32 {
	var latest uint32
	for _, record := range records {
		if record.Sequence > latest {
			latest = record.Sequence
		}
	}
	return latest
}

func parseHorizonOperationEvent(event *SSEEvent, query HorizonStreamQuery) (*Record, string) {
	if event == nil || event.Data == "" {
		return nil, ""
	}
	decoder := json.NewDecoder(strings.NewReader(event.Data))
	decoder.UseNumber()
	var payload map[string]any
	if err := decoder.Decode(&payload); err != nil {
		return nil, ""
	}

	cursor := stringField(payload, "paging_token")
	if cursor == "" {
		cursor = stringField(payload, "id")
	}
	if cursor == "" {
		cursor = event.ID
	}

	operationType := stringField(payload, "type")
	if len(query.Types) > 0 && !containsStringFold(query.Types, operationType) {
		return nil, ""
	}
	sourceAccount := stringField(payload, "source_account")
	if len(query.SourceAccounts) > 0 && !containsExact(query.SourceAccounts, sourceAccount) {
		return nil, ""
	}

	ledger := uint32Field(payload, "ledger", "ledger_sequence", "ledger_attr")
	token, hasToken := parseHorizonToken(cursor)
	if ledger == 0 && hasToken {
		ledger = uint32(token.LedgerSequence) //nolint:gosec // TOID ledgers are non-negative
	}
	if ledger == 0 {
		ledger = uint32Field(payload, "lp")
	}

	var txIndex, opIndex uint32
	if hasToken {
		txIndex = uint32(token.TransactionOrder) //nolint:gosec // TOID fields are non-negative
		opIndex = uint32(token.OperationOrder)   //nolint:gosec // TOID fields are non-negative
	}

	id := cursor
	if hasToken {
		id = fmt.Sprintf("%010d-%04d-%02d", ledger, txIndex, opIndex)
	} else if id == "" {
		id = fmt.Sprintf("%020d", ledger)
	}

	successful := boolField(payload, "transaction_successful")
	record := &Record{
		ID:       id,
		Sequence: ledger,
		Kind:     KindOperation,
		Operation: &Operation{
			Index:           opIndex,
			TxIndex:         txIndex,
			Type:            operationType,
			SourceAccount:   sourceAccount,
			TransactionHash: stringField(payload, "transaction_hash"),
		},
	}
	if successful {
		record.Operation.ResultCode = "success"
	} else if _, ok := payload["transaction_successful"]; ok {
		record.Operation.ResultCode = "failed"
	}
	if createdAt := stringField(payload, "created_at"); createdAt != "" {
		if parsed, err := time.Parse(time.RFC3339, createdAt); err == nil {
			record.Time = parsed.UTC()
		}
	}
	if txHash := record.Operation.TransactionHash; txHash != "" {
		record.Transaction = &Transaction{Hash: txHash, Index: txIndex, Successful: successful}
	}
	return record, cursor
}

func parseHorizonToken(cursor string) (toid.ID, bool) {
	if cursor == "" {
		return toid.ID{}, false
	}
	n, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil || n <= 0 {
		return toid.ID{}, false
	}
	parsed := toid.Parse(n)
	if parsed.LedgerSequence <= 0 {
		return toid.ID{}, false
	}
	return parsed, true
}

func stringField(payload map[string]any, key string) string {
	if value, ok := payload[key].(string); ok {
		return strings.TrimSpace(value)
	}
	return ""
}

func boolField(payload map[string]any, key string) bool {
	value, ok := payload[key].(bool)
	return ok && value
}

func uint32Field(payload map[string]any, keys ...string) uint32 {
	for _, key := range keys {
		switch value := payload[key].(type) {
		case json.Number:
			if n, err := value.Int64(); err == nil && n > 0 {
				return uint32(n) //nolint:gosec // ledger sequences are non-negative
			}
		case float64:
			if value > 0 {
				return uint32(value) //nolint:gosec // ledger sequences are non-negative
			}
		case string:
			if n, err := strconv.ParseUint(value, 10, 32); err == nil {
				return uint32(n)
			}
		}
	}
	return 0
}

func containsStringFold(values []string, target string) bool {
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), target) {
			return true
		}
	}
	return false
}

func containsExact(values []string, target string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == target {
			return true
		}
	}
	return false
}
