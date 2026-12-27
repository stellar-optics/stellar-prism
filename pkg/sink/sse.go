package sink

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// sseFilter narrows a browser's /events feed to the requested contracts and
// topics. Multiple values are ORed within a category and ANDed across them.
type sseFilter struct {
	contracts map[string]struct{}
	topics    []string
	patterns  *stream.TopicPatternMatcher
}

func newSSEFilter(query url.Values) *sseFilter {
	contracts := splitFilterValues(query["contract"])
	topics := splitFilterValues(query["topic"])
	if len(contracts) == 0 && len(topics) == 0 {
		return nil
	}
	f := &sseFilter{topics: topics}
	if len(contracts) > 0 {
		f.contracts = make(map[string]struct{}, len(contracts))
		for _, id := range contracts {
			f.contracts[id] = struct{}{}
		}
	}
	if len(topics) > 0 {
		patterns := make([]string, 0, len(topics))
		for _, topic := range topics {
			if _, err := stream.CompileTopicPattern(topic); err == nil {
				patterns = append(patterns, topic)
			}
		}
		if len(patterns) > 0 {
			if matcher, err := stream.CompileTopicPatternMatcher(patterns); err == nil {
				f.patterns = matcher
			}
		}
	}
	return f
}

func splitFilterValues(values []string) []string {
	var out []string
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		for _, part := range strings.Split(value, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			if _, ok := seen[part]; ok {
				continue
			}
			seen[part] = struct{}{}
			out = append(out, part)
		}
	}
	return out
}

func (f *sseFilter) match(r stream.Record) bool {
	if f == nil {
		return true
	}
	if r.Event == nil {
		return false
	}
	if f.contracts != nil {
		if _, ok := f.contracts[r.Event.ContractID]; !ok {
			return false
		}
	}
	if len(f.topics) == 0 {
		return true
	}
	if f.patterns != nil && f.patterns.MatchesXDR(r.Event.TopicXDR) {
		return true
	}
	for _, segment := range r.Event.TopicXDR {
		for _, topic := range f.topics {
			if segment == topic || topicSegmentMatches(segment, topic) {
				return true
			}
		}
	}
	return false
}

func topicSegmentMatches(segment, topic string) bool {
	return stream.TopicSegmentMatches(segment, topic)
}

// SseServerSink broadcasts NDJSON records at /events. Replay retains the latest
// 1024 records in memory; an unknown/expired Last-Event-ID receives HTTP 409.
// Replay does not survive process restarts. Slow clients are disconnected and
// may replay.
//
// Clients may narrow the feed with query filters:
//
//	GET /events?contract=C...&contract=C...&topic=transfer
//
// Multiple contract or topic values are ORed within their category and ANDed
// across categories. A topic matches either a raw base64 XDR segment or the
// decoded topic text, so a browser can ask for ?topic=transfer directly.
//
// See docs/tutorials/web_streaming_sse_websocket.md for browser examples and
// the supported filtering and resume behavior.
type SseServerSink struct {
	hub            *broadcastHub
	pingInterval   time.Duration
	authToken      string
	onAuthReject   func()
	allowedOrigins []string
	auth           *Authenticator
}

// SSE is kept as an alias for the original exported name.
type SSE = SseServerSink

// NewSseServerSink constructs an SSE sink with bounded replay and 15-second
// keepalives.
func NewSseServerSink() *SseServerSink {
	return &SseServerSink{hub: newBroadcastHub(1024), pingInterval: 15 * time.Second}
}

// NewSSE is kept for callers of the original constructor.
func NewSSE() *SSE { return NewSseServerSink() }

// SetPingInterval overrides the heartbeat interval. A non-positive duration
// restores the 15-second default.
func (s *SseServerSink) SetPingInterval(d time.Duration) {
	if d <= 0 {
		d = 15 * time.Second
	}
	s.pingInterval = d
}

// SetAuth requires Authorization: Bearer <token> on every request. An empty
// token disables authentication. onReject, when set, is called for each
// rejected request so the caller can count it in metrics.
func (s *SseServerSink) SetAuth(token string, onReject func()) {
	s.authToken = token
	s.onAuthReject = onReject
}

// SetAllowedOrigins configures the CORS Origin allowlist for browser clients.
func (s *SseServerSink) SetAllowedOrigins(origins []string) {
	s.allowedOrigins = append([]string(nil), origins...)
}

// SetAuthenticator configures multi-token, scoped, and JWT authentication.
func (s *SseServerSink) SetAuthenticator(auth *Authenticator) {
	s.auth = auth
}

// SetMaxClients limits concurrent SSE subscribers. Zero or a negative value
// disables the cap.
func (s *SseServerSink) SetMaxClients(n int) { s.hub.setMaxClients(n) }

// SetClientBuffer sets the per-client live queue depth.
func (s *SseServerSink) SetClientBuffer(n int) { s.hub.setClientBuffer(n) }

// SetReplayCapacity changes how many recent records are retained for replay.
func (s *SseServerSink) SetReplayCapacity(n int) { s.hub.setReplayCapacity(n) }

// BroadcastMetrics returns this hub's active-client and drop counters.
func (s *SseServerSink) BroadcastMetrics() BroadcastMetrics { return s.hub.metrics() }

// SubscriberCount reports how many SSE clients are subscribed.
func (s *SseServerSink) SubscriberCount() int { return s.hub.clientCount() }

// Emit implements stream.Sink.
func (s *SseServerSink) Emit(r stream.Record) error {
	if strings.ContainsAny(r.ID, "\r\n\x00") || r.ID == "" {
		return fmt.Errorf("sse: invalid event ID")
	}
	return s.hub.emit(r)
}

// Flush implements stream.Sink; records are queued immediately.
func (s *SseServerSink) Flush() error { return nil }

// Close disconnects clients and rejects future writes.
func (s *SseServerSink) Close() error { return s.hub.close() }

// SSEPath is the path an SseServerSink serves its stream at; every other
// path answers 404. docs/api/asyncapi.yaml and docs/api/openapi.yaml describe
// it, and a test keeps them in step.
const SSEPath = "/events"

// SSEPaths lists every path an SseServerSink serves.
func SSEPaths() []string { return []string{SSEPath} }

// ServeHTTP implements http.Handler.
func (s *SseServerSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != SSEPath {
		http.NotFound(w, r)
		return
	}
	if origin := r.Header.Get("Origin"); origin != "" && len(s.allowedOrigins) > 0 {
		if !OriginAllowed(origin, s.allowedOrigins) {
			rejectForbidden(w, s.onAuthReject)
			return
		}
		allowOrigin := origin
		for _, a := range s.allowedOrigins {
			if strings.TrimSpace(a) == "*" {
				allowOrigin = "*"
				break
			}
		}
		w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Last-Event-ID")
	}
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	principal, ok := authenticateHTTP(w, r, s.authToken, s.onAuthReject, s.auth, "sse")
	if !ok {
		return
	}
	if _, ok := w.(http.Flusher); !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	filter := newSSEFilter(r.URL.Query())
	if principal != nil && filter != nil {
		for contract := range filter.contracts {
			if !principal.AllowContract(contract) {
				s.auth.RecordForbidden(principal.ClientID, "sse")
				http.Error(w, "forbidden: contract outside token scope", http.StatusForbidden)
				return
			}
		}
		for _, topic := range filter.topics {
			if !principal.AllowTopic(topic) {
				s.auth.RecordForbidden(principal.ClientID, "sse")
				http.Error(w, "forbidden: topic outside token scope", http.StatusForbidden)
				return
			}
		}
	}
	var match func(stream.Record) bool
	switch {
	case principal != nil && filter != nil:
		match = func(rec stream.Record) bool {
			return principal.AllowRecord(rec) && filter.match(rec)
		}
	case principal != nil:
		match = principal.AllowRecord
	case filter != nil:
		match = filter.match
	}
	c, err := s.hub.subscribe(r.Header.Get("Last-Event-ID"), match)
	if err != nil {
		code := http.StatusServiceUnavailable
		if errors.Is(err, errReplayExpired) {
			code = http.StatusConflict
		}
		if errors.Is(err, errTooManyClients) {
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, err.Error(), code)
		return
	}
	defer s.hub.remove(c)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	write := func(data string) error {
		if err := rc.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		if _, err := fmt.Fprint(w, data); err != nil {
			return err
		}
		return rc.Flush()
	}
	if err := write(": connected\n\n"); err != nil {
		return
	}
	ticker := time.NewTicker(s.pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case m, ok := <-c.queue:
			if !ok {
				if c.Lagged() {
					payload, _ := json.Marshal(struct {
						Reason          string `json:"reason"`
						LastDeliveredID string `json:"last_delivered_id"`
					}{Reason: "lagged", LastDeliveredID: c.LastDeliveredID()})
					_ = write("event: lagged\ndata: " + string(payload) + "\n\n")
				}
				return
			}
			if err := write("id: " + m.id + "\ndata: " + string(m.data) + "\n\n"); err != nil {
				return
			}
		case <-ticker.C:
			if err := write(": ping\n\n"); err != nil {
				return
			}
		}
	}
}
