package sink

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// WebSocketServerSink broadcasts raw NDJSON-shaped records at /events (also
// /ws). Connections initially receive all events. The first subscription
// restricts that feed. Contract and topic subscriptions are ORed within a
// category and ANDed across categories. Topics match an exact base64 XDR topic
// segment or its decoded symbol/string text.
//
// Clients may use either the original message shape:
//
//	{"subscribe": "contract", "id": "C..."}
//
// or the interactive action shape:
//
//	{"action": "subscribe", "contract": "C..."}
//	{"action": "unsubscribe", "contract": "C..."}
//	{"action": "reset"}
//
// Same-origin browser requests are required by the standard upgrader.
//
// See docs/tutorials/web_streaming_sse_websocket.md for the subscription
// protocol and browser examples.
type WebSocketServerSink struct {
	hub            *broadcastHub
	mu             sync.Mutex
	connections    map[*websocket.Conn]struct{}
	closed         bool
	authToken      string
	onAuthReject   func()
	auth           *Authenticator
	allowedOrigins []string
}

// WebSocket is kept as an alias for the original exported name.
type WebSocket = WebSocketServerSink

const wsReplayCapacity = 1024

// NewWebSocketServerSink constructs a bounded, concurrent WebSocket sink with
// a 1,024-record in-memory replay ring and permessage-deflate negotiation.
func NewWebSocketServerSink() *WebSocketServerSink {
	return &WebSocketServerSink{
		hub:         newBroadcastHub(wsReplayCapacity),
		connections: make(map[*websocket.Conn]struct{}),
	}
}

// NewWebSocket is kept for callers of the original constructor.
func NewWebSocket() *WebSocket { return NewWebSocketServerSink() }

// ConnectionCount reports how many WebSocket connections are registered.
func (s *WebSocketServerSink) ConnectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.connections)
}

// SubscriberCount reports how many connections are subscribed to the hub.
func (s *WebSocketServerSink) SubscriberCount() int { return s.hub.clientCount() }

// SetAuth requires Authorization: Bearer <token> on the WebSocket handshake.
// An empty token disables authentication. onReject, when set, is called for
// each rejected request so the caller can count it in metrics.
func (s *WebSocketServerSink) SetAuth(token string, onReject func()) {
	s.authToken = token
	s.onAuthReject = onReject
}

// SetAllowedOrigins configures the Origin allowlist for WebSocket upgrades.
// When empty, gorilla/websocket's default same-origin check is enforced.
func (s *WebSocketServerSink) SetAllowedOrigins(origins []string) {
	s.allowedOrigins = append([]string(nil), origins...)
}

// SetAuthenticator configures multi-token, scoped, and JWT authentication.
func (s *WebSocketServerSink) SetAuthenticator(auth *Authenticator) {
	s.auth = auth
}

// SetMaxClients limits concurrent WebSocket subscribers. Zero disables the cap.
func (s *WebSocketServerSink) SetMaxClients(n int) { s.hub.setMaxClients(n) }

// SetClientBuffer sets the per-client live queue depth.
func (s *WebSocketServerSink) SetClientBuffer(n int) { s.hub.setClientBuffer(n) }

// SetReplayCapacity changes how many recent records are retained for replay.
func (s *WebSocketServerSink) SetReplayCapacity(n int) { s.hub.setReplayCapacity(n) }

// BroadcastMetrics returns this hub's active-client and drop counters.
func (s *WebSocketServerSink) BroadcastMetrics() BroadcastMetrics { return s.hub.metrics() }

// Emit implements stream.Sink.
func (s *WebSocketServerSink) Emit(r stream.Record) error { return s.hub.emit(r) }

// Flush implements stream.Sink.
func (s *WebSocketServerSink) Flush() error { return nil }

// Close sends a going-away control frame and releases every client connection.
func (s *WebSocketServerSink) Close() error {
	s.mu.Lock()
	s.closed = true
	deadline := time.Now().Add(time.Second)
	for c := range s.connections {
		if err := c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutdown"), deadline); err != nil {
			// A disconnected peer still needs its transport released.
			_ = c.Close()
			continue
		}
		_ = c.Close()
	}
	s.connections = make(map[*websocket.Conn]struct{})
	s.mu.Unlock()
	return s.hub.close()
}

type subscriptions struct {
	mu                sync.RWMutex
	contracts, topics map[string]bool
}

const maxWSSubscriptions = 128

func (s *subscriptions) match(r stream.Record) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.contracts) == 0 && len(s.topics) == 0 {
		return true
	}
	if r.Event == nil {
		return false
	}
	if len(s.contracts) > 0 && !s.contracts[r.Event.ContractID] {
		return false
	}
	if len(s.topics) > 0 {
		for _, segment := range r.Event.TopicXDR {
			if s.topics[segment] {
				return true
			}
		}
		for _, segment := range r.Event.TopicXDR {
			for topic := range s.topics {
				if topicSegmentMatches(segment, topic) {
					return true
				}
			}
		}
		return false
	}
	return true
}

type wsSubscriptionRequest struct {
	Action      string   `json:"action"`
	Subscribe   string   `json:"subscribe"`
	Unsubscribe string   `json:"unsubscribe"`
	ID          string   `json:"id"`
	Contract    string   `json:"contract"`
	Topic       string   `json:"topic"`
	Contracts   []string `json:"contracts"`
	Topics      []string `json:"topics"`
	All         bool     `json:"all"`
	ResumeFrom  string   `json:"resume_from"`
}

type wsReply struct {
	data       []byte
	nextClient *broadcastClient
}

func (s *subscriptions) snapshot() (contracts, topics []string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id := range s.contracts {
		contracts = append(contracts, id)
	}
	for topic := range s.topics {
		topics = append(topics, topic)
	}
	sort.Strings(contracts)
	sort.Strings(topics)
	return contracts, topics
}

func (s *subscriptions) clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.contracts)
	clear(s.topics)
}

func (s *subscriptions) remove(contracts, topics []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range contracts {
		delete(s.contracts, id)
	}
	for _, topic := range topics {
		delete(s.topics, topic)
	}
}

// apply validates one client message and updates the subscription set. It
// returns the acknowledgement or an error message, never both.
func (s *subscriptions) apply(req wsSubscriptionRequest) map[string]any {
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		switch strings.ToLower(strings.TrimSpace(req.Unsubscribe)) {
		case "contract":
			action = "unsubscribe"
		case "topic":
			action = "unsubscribe"
		}
		if action == "" && req.Unsubscribe != "" {
			action = "unsubscribe"
		}
		if action == "" && req.Subscribe != "" {
			action = "subscribe"
		}
		if action == "" && (req.Contract != "" || req.Topic != "" || len(req.Contracts) > 0 || len(req.Topics) > 0) {
			action = "subscribe"
		}
		if action == "" && strings.TrimSpace(req.ResumeFrom) != "" {
			action = "resume"
		}
		if action == "" {
			action = "list"
		}
	}

	contracts := append([]string(nil), req.Contracts...)
	topics := append([]string(nil), req.Topics...)
	if req.Contract != "" {
		contracts = append(contracts, req.Contract)
	}
	if req.Topic != "" {
		topics = append(topics, req.Topic)
	}
	switch strings.ToLower(strings.TrimSpace(req.Subscribe)) {
	case "contract":
		if req.ID != "" {
			contracts = append(contracts, req.ID)
		}
	case "topic":
		if req.ID != "" {
			topics = append(topics, req.ID)
		}
	}
	switch strings.ToLower(strings.TrimSpace(req.Unsubscribe)) {
	case "contract":
		if req.ID != "" {
			contracts = append(contracts, req.ID)
		}
	case "topic":
		if req.ID != "" {
			topics = append(topics, req.ID)
		}
	default:
		if req.Unsubscribe != "" && req.ID == "" {
			contracts = append(contracts, req.Unsubscribe)
		}
	}
	contracts = compactStrings(contracts)
	topics = compactStrings(topics)

	switch action {
	case "subscribe":
		if len(contracts) == 0 && len(topics) == 0 {
			return map[string]any{"error": "subscribe needs a contract, a topic, or both"}
		}
		s.mu.Lock()
		added := 0
		for _, id := range contracts {
			if !s.contracts[id] {
				added++
			}
		}
		for _, topic := range topics {
			if !s.topics[topic] {
				added++
			}
		}
		if len(s.contracts)+len(s.topics)+added > maxWSSubscriptions {
			s.mu.Unlock()
			return map[string]any{"error": "subscription limit reached"}
		}
		for _, id := range contracts {
			s.contracts[id] = true
		}
		for _, topic := range topics {
			s.topics[topic] = true
		}
		s.mu.Unlock()
		reply := map[string]any{"action": "subscribe", "added": added}
		switch {
		case req.Subscribe != "":
			reply["subscribed"] = strings.ToLower(strings.TrimSpace(req.Subscribe))
		case len(contracts) > 0 && len(topics) > 0:
			reply["subscribed"] = "all"
		case len(contracts) > 0:
			reply["subscribed"] = "contract"
		default:
			reply["subscribed"] = "topic"
		}
		if req.ID != "" {
			reply["id"] = req.ID
		}
		if len(contracts) > 0 {
			reply["contract"] = contracts[0]
		}
		if len(topics) > 0 {
			reply["topic"] = topics[0]
		}
		s.decorate(reply)
		return reply
	case "unsubscribe":
		if !req.All && len(contracts) == 0 && len(topics) == 0 && req.Unsubscribe != "" {
			kind := strings.ToLower(strings.TrimSpace(req.Unsubscribe))
			if kind != "contract" && kind != "topic" {
				return map[string]any{"error": "unsubscribe needs a contract or topic"}
			}
		}
		if req.All || (len(contracts) == 0 && len(topics) == 0) {
			s.clear()
		} else {
			s.remove(contracts, topics)
		}
		reply := map[string]any{"action": "unsubscribe"}
		if req.Unsubscribe != "" {
			reply["unsubscribed"] = strings.ToLower(strings.TrimSpace(req.Unsubscribe))
		}
		if req.ID != "" {
			reply["id"] = req.ID
		}
		s.decorate(reply)
		return reply
	case "reset", "clear", "unsubscribe_all", "unsubscribe-all":
		s.clear()
		reply := map[string]any{"action": "reset"}
		s.decorate(reply)
		return reply
	case "list", "subscriptions":
		reply := map[string]any{"action": "list"}
		s.decorate(reply)
		return reply
	case "resume":
		if strings.TrimSpace(req.ResumeFrom) == "" {
			return map[string]any{"error": "resume needs resume_from"}
		}
		reply := map[string]any{"action": "resume", "resume_from": strings.TrimSpace(req.ResumeFrom)}
		s.decorate(reply)
		return reply
	default:
		return map[string]any{"error": "expected action=subscribe|unsubscribe|reset|resume and a contract or topic"}
	}
}

func (s *subscriptions) decorate(reply map[string]any) {
	contracts, topics := s.snapshot()
	reply["activeContracts"] = contracts
	reply["activeTopics"] = topics
}

func principalAllowsWSRequest(p *AuthPrincipal, req wsSubscriptionRequest) bool {
	if p == nil {
		return true
	}
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "unsubscribe" || action == "reset" || action == "clear" || action == "unsubscribe_all" || action == "unsubscribe-all" || action == "list" || action == "subscriptions" || action == "resume" {
		return true
	}
	for _, c := range req.Contracts {
		if c = strings.TrimSpace(c); c != "" && !p.AllowContract(c) {
			return false
		}
	}
	if c := strings.TrimSpace(req.Contract); c != "" && !p.AllowContract(c) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(req.Subscribe), "contract") && strings.TrimSpace(req.ID) != "" {
		if !p.AllowContract(strings.TrimSpace(req.ID)) {
			return false
		}
	}
	for _, t := range req.Topics {
		if t = strings.TrimSpace(t); t != "" && !p.AllowTopic(t) {
			return false
		}
	}
	if t := strings.TrimSpace(req.Topic); t != "" && !p.AllowTopic(t) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(req.Subscribe), "topic") && strings.TrimSpace(req.ID) != "" {
		if !p.AllowTopic(strings.TrimSpace(req.ID)) {
			return false
		}
	}
	return true
}

func compactStrings(values []string) []string {
	out := values[:0]
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

// WebSocket paths: the stream is served at WebSocketPath, and at
// WebSocketAliasPath for clients that expect a dedicated WebSocket path.
// docs/api/asyncapi.yaml describes both, and a test keeps it in step.
const (
	WebSocketPath      = "/events"
	WebSocketAliasPath = "/ws"
)

// WebSocketPaths lists every path a WebSocketServerSink serves.
func WebSocketPaths() []string { return []string{WebSocketPath, WebSocketAliasPath} }

// ServeHTTP upgrades a client and handles dynamic subscription messages.
func (s *WebSocketServerSink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != WebSocketPath && r.URL.Path != WebSocketAliasPath {
		http.NotFound(w, r)
		return
	}
	if len(s.allowedOrigins) > 0 {
		if origin := r.Header.Get("Origin"); origin != "" && !OriginAllowed(origin, s.allowedOrigins) {
			rejectForbidden(w, s.onAuthReject)
			return
		}
	}
	principal, subprotocol, ok := authenticateWS(w, r, s.authToken, s.onAuthReject, s.auth)
	if !ok {
		return
	}
	subs := &subscriptions{contracts: map[string]bool{}, topics: map[string]bool{}}
	match := subs.match
	if principal != nil {
		match = func(rec stream.Record) bool {
			return principal.AllowRecord(rec) && subs.match(rec)
		}
	}
	lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if lastID == "" {
		lastID = strings.TrimSpace(r.URL.Query().Get("resume_from"))
	}
	c, err := s.hub.subscribe(lastID, match)
	if err != nil {
		if errors.Is(err, errReplayExpired) {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if errors.Is(err, errTooManyClients) {
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	u := websocket.Upgrader{
		HandshakeTimeout:  5 * time.Second,
		EnableCompression: true,
	}
	if len(s.allowedOrigins) > 0 {
		allowed := s.allowedOrigins
		u.CheckOrigin = func(r *http.Request) bool {
			return OriginAllowed(r.Header.Get("Origin"), allowed)
		}
	}
	var respHeader http.Header
	if subprotocol != "" {
		respHeader = http.Header{"Sec-WebSocket-Protocol": []string{subprotocol}}
	}
	conn, err := u.Upgrade(w, r, respHeader)
	if err != nil {
		s.hub.remove(c)
		return
	}
	defer func() { _ = conn.Close() }()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.hub.remove(c)
		return
	}
	s.connections[conn] = struct{}{}
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.connections, conn); s.mu.Unlock() }()

	var clientMu sync.Mutex
	activeClient := c
	defer func() {
		clientMu.Lock()
		s.hub.remove(activeClient)
		clientMu.Unlock()
	}()

	done := make(chan struct{})
	closed := make(chan struct{})
	defer close(closed)
	replies := make(chan wsReply, 16)
	conn.SetReadLimit(64 << 10)
	if err := conn.SetReadDeadline(time.Now().Add(45 * time.Second)); err != nil {
		return
	}
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(45 * time.Second)) })
	go func() {
		defer close(done)
		for {
			var req wsSubscriptionRequest
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			var replyMap map[string]any
			if principal != nil && !principalAllowsWSRequest(principal, req) {
				if s.auth != nil {
					s.auth.RecordForbidden(principal.ClientID, "ws")
				}
				replyMap = map[string]any{"error": ErrForbidden.Error(), "code": "forbidden"}
			} else {
				replyMap = subs.apply(req)
			}
			var nextClient *broadcastClient
			if resumeFrom := strings.TrimSpace(req.ResumeFrom); resumeFrom != "" && replyMap["error"] == nil {
				clientMu.Lock()
				replayedClient, replayed, err := s.hub.resubscribe(activeClient, resumeFrom, match)
				if err != nil {
					clientMu.Unlock()
					code := "resume_failed"
					if errors.Is(err, errReplayExpired) {
						code = "replay_expired"
					}
					replyMap = map[string]any{"error": err.Error(), "code": code}
				} else {
					activeClient = replayedClient
					clientMu.Unlock()
					nextClient = replayedClient
					replyMap["resume_from"] = resumeFrom
					replyMap["replayed"] = replayed
				}
			}
			data, err := json.Marshal(replyMap)
			if err != nil {
				return
			}
			// Apply backpressure by blocking on replies rather than dropping
			// acknowledgements or closing the connection on bursty requests.
			select {
			case replies <- wsReply{data: data, nextClient: nextClient}:
			case <-r.Context().Done():
				return
			case <-closed:
				return
			}
		}
	}()
	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	write := func(data []byte) error {
		if err := conn.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		return conn.WriteMessage(websocket.TextMessage, data)
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case <-done:
			return
		case reply := <-replies:
			if err := write(reply.data); err != nil {
				return
			}
			if reply.nextClient != nil {
				c = reply.nextClient
			}
		case m, ok := <-c.queue:
			if !ok {
				if c.Lagged() {
					msg := websocket.FormatCloseMessage(WSCloseLagged,
						fmt.Sprintf("lagged: last delivered id %s", c.LastDeliveredID()))
					_ = conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(5*time.Second))
				}
				return
			}
			if match(m.record) {
				if err := write(m.data); err != nil {
					return
				}
			}
		case <-ping.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				return
			}
		}
	}
}
