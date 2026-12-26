package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// DefaultElasticsearchMaxResponseBytes is the default cap applied while
// streaming a bulk response. It replaces the old hard 64 KiB truncation.
const DefaultElasticsearchMaxResponseBytes int64 = 16 << 20

// ElasticsearchItemError describes one failed item in a bulk response.
type ElasticsearchItemError struct {
	Record     stream.Record
	Status     int
	Type       string
	Reason     string
	Retriable  bool
	// DeadLettered is true for permanent (non-retriable) failures.
	DeadLettered bool
}

// ElasticsearchStats is a snapshot of per-item bulk outcomes.
type ElasticsearchStats struct {
	Indexed      uint64
	Retriable    uint64
	DeadLettered uint64
}

type ElasticsearchOptions struct {
	URL       string
	Index     string
	Username  string
	Password  string
	APIKey    string
	BatchSize int
	MaxDelay  time.Duration
	// Decode controls whether XDR fields are rendered using the same schema as
	// --json. The CLI sets it to !--raw.
	Decode bool
	Client *http.Client
	Now    func() time.Time
	// Context bounds every bulk HTTP request. Nil means context.Background().
	Context context.Context
	// MaxResponseBytes caps the bulk response body read while decoding it.
	// Zero uses DefaultElasticsearchMaxResponseBytes.
	MaxResponseBytes int64
	// OnItemError observes each failed bulk item. Retriable items stay in the
	// batch for the next Flush; permanent items (4xx other than 429) are
	// dropped after this callback, which is where a caller can DLQ them.
	OnItemError func(ElasticsearchItemError)
}

// ElasticsearchSink indexes records through the Elasticsearch/OpenSearch bulk
// API. Each record's stable ID is the document ID, making retries idempotent.
type ElasticsearchSink struct {
	opts     ElasticsearchOptions
	http     *http.Client
	now      func() time.Time
	ctx      context.Context
	mu       sync.Mutex
	buf      []stream.Record
	timer    *time.Timer
	closed   bool
	asyncErr error
	stats    ElasticsearchStats
}

func NewElasticsearchSink(opts ElasticsearchOptions) (*ElasticsearchSink, error) {
	u, err := url.Parse(strings.TrimSpace(opts.URL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("elasticsearch: URL must be an absolute http(s) URL")
	}
	if strings.TrimSpace(opts.Index) == "" {
		return nil, fmt.Errorf("elasticsearch: index is required")
	}
	if opts.BatchSize < 0 || opts.MaxDelay < 0 {
		return nil, fmt.Errorf("elasticsearch: batch size and delay must not be negative")
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 100
	}
	if opts.Client == nil {
		opts.Client = &http.Client{Timeout: 10 * time.Second}
	}
	opts.Client = noRedirectHTTPClient(opts.Client)
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Context == nil {
		opts.Context = context.Background()
	}
	if opts.MaxResponseBytes <= 0 {
		opts.MaxResponseBytes = DefaultElasticsearchMaxResponseBytes
	}
	return &ElasticsearchSink{opts: opts, http: opts.Client, now: opts.Now, ctx: opts.Context}, nil
}

// Stats returns a snapshot of per-item bulk outcomes.
func (s *ElasticsearchSink) Stats() ElasticsearchStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *ElasticsearchSink) Emit(r stream.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("elasticsearch: emit after close")
	}
	if s.asyncErr != nil {
		return s.asyncErr
	}
	s.buf = append(s.buf, r)
	if len(s.buf) >= s.opts.BatchSize {
		return s.flushLocked()
	}
	if s.opts.MaxDelay > 0 && s.timer == nil {
		s.timer = time.AfterFunc(s.opts.MaxDelay, s.flushOnTimer)
	}
	return nil
}
func (s *ElasticsearchSink) EmitBatch(records []stream.Record) error {
	for _, r := range records {
		if err := s.Emit(r); err != nil {
			return err
		}
	}
	return nil
}
func (s *ElasticsearchSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.flushLocked(); err != nil {
		return err
	}
	return s.asyncErr
}
func (s *ElasticsearchSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.flushLocked()
}
func (s *ElasticsearchSink) flushOnTimer() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if err := s.flushLocked(); err != nil {
		s.asyncErr = err
	}
}
func (s *ElasticsearchSink) flushLocked() error {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	if len(s.buf) == 0 {
		return nil
	}
	records := s.buf
	retry, err := s.postBulk(records)
	// Only records that can succeed on a retry stay buffered. Items that were
	// indexed or permanently rejected are removed from the batch.
	s.buf = retry
	if err != nil {
		return err
	}
	return nil
}
// maxBytesReader fails once more than n bytes have been read, so an
// oversized bulk response is detected instead of silently truncated.
type maxBytesReader struct {
	r    io.Reader
	n    int64
	read int64
}

var errBulkResponseTooLarge = fmt.Errorf("elasticsearch: bulk response exceeds configured limit")

func (m *maxBytesReader) Read(p []byte) (int, error) {
	remaining := m.n + 1 - m.read
	if remaining <= 0 {
		return 0, errBulkResponseTooLarge
	}
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := m.r.Read(p)
	m.read += int64(n)
	if m.read > m.n {
		return 0, errBulkResponseTooLarge
	}
	return n, err
}

func (s *ElasticsearchSink) postBulk(records []stream.Record) ([]stream.Record, error) {
	var body bytes.Buffer
	for _, r := range records {
		day := r.Time
		if day.IsZero() {
			day = s.now()
		}
		meta, err := json.Marshal(map[string]any{"index": map[string]any{"_index": s.opts.Index + "-" + day.UTC().Format("2006.01.02"), "_id": r.ID}})
		if err != nil {
			return records, fmt.Errorf("elasticsearch: marshal bulk action: %w", err)
		}
		doc, err := MarshalRecord(r, s.opts.Decode)
		if err != nil {
			return records, fmt.Errorf("elasticsearch: marshal record: %w", err)
		}
		body.Write(meta)
		body.WriteByte('\n')
		body.Write(doc)
		body.WriteByte('\n')
	}
	req, err := http.NewRequestWithContext(s.ctx, http.MethodPost, strings.TrimRight(s.opts.URL, "/")+"/_bulk", &body)
	if err != nil {
		return records, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if s.opts.APIKey != "" {
		req.Header.Set("Authorization", "ApiKey "+s.opts.APIKey)
	} else if s.opts.Username != "" {
		req.SetBasicAuth(s.opts.Username, s.opts.Password)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return records, fmt.Errorf("elasticsearch: bulk request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return records, fmt.Errorf("elasticsearch: bulk request returned redirect %s (not followed): %s", resp.Status, strings.TrimSpace(string(data)))
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return records, fmt.Errorf("elasticsearch: bulk request returned %s: %s", resp.Status, strings.TrimSpace(string(data)))
	}
	var reply struct {
		Errors bool              `json:"errors"`
		Items  []json.RawMessage `json:"items"`
	}
	decoder := json.NewDecoder(&maxBytesReader{r: resp.Body, n: s.opts.MaxResponseBytes})
	if err := decoder.Decode(&reply); err != nil {
		return records, fmt.Errorf("elasticsearch: malformed bulk response: %w", err)
	}
	if !reply.Errors && len(reply.Items) == 0 {
		return nil, nil
	}
	if len(reply.Items) == 0 {
		return records, fmt.Errorf("elasticsearch: bulk response contains failed items")
	}

	var retry []stream.Record
	for i, raw := range reply.Items {
		var entry map[string]struct {
			Status int `json:"status"`
			Error  *struct {
				Type   string `json:"type"`
				Reason string `json:"reason"`
			} `json:"error"`
		}
		if err := json.Unmarshal(raw, &entry); err != nil {
			return records, fmt.Errorf("elasticsearch: malformed bulk item %d: %w", i, err)
		}
		for _, item := range entry {
			if item.Status >= 200 && item.Status < 300 {
				s.stats.Indexed++
				continue
			}
			var record stream.Record
			if i < len(records) {
				record = records[i]
			}
			itemErr := ElasticsearchItemError{Record: record, Status: item.Status}
			if item.Error != nil {
				itemErr.Type = item.Error.Type
				itemErr.Reason = item.Error.Reason
			}
			if item.Status == http.StatusTooManyRequests || item.Status >= 500 || item.Status == 0 {
				itemErr.Retriable = true
				s.stats.Retriable++
				if i < len(records) {
					retry = append(retry, record)
				}
			} else {
				// Permanent per-item failure (mapping error, 400, ...): do not
				// retry the whole batch, report the item so the caller can DLQ it.
				itemErr.DeadLettered = true
				s.stats.DeadLettered++
			}
			if s.opts.OnItemError != nil {
				s.opts.OnItemError(itemErr)
			}
		}
	}
	if len(retry) > 0 {
		return retry, fmt.Errorf("elasticsearch: %d of %d bulk items failed with retriable status", len(retry), len(records))
	}
	return nil, nil
}
