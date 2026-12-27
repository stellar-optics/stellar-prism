package sink

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

var errBroadcastClosed = errors.New("broadcast sink closed")
var errReplayExpired = errors.New("Last-Event-ID is not in replay history")
var errTooManyClients = errors.New("broadcast: maximum client count reached")

const (
	defaultBroadcastMaxClients  = 1024
	defaultBroadcastClientQueue = 64
	// WSCloseLagged is the WebSocket close code sent to a subscriber whose
	// queue overflowed. 1013 (Try Again Later) tells clients to reconnect and
	// resume from the last delivered ID.
	WSCloseLagged = 1013
)

// BroadcastMetrics is a snapshot of the hub-wide connection/drop counters.
type BroadcastMetrics struct {
	ActiveClients  int    `json:"active_clients"`
	DroppedClients uint64 `json:"dropped_clients"`
	LostFrames     uint64 `json:"lost_frames"`
}

var (
	broadcastActiveClients  atomic.Int64
	broadcastDroppedClients atomic.Uint64
	broadcastLostFrames     atomic.Uint64
)

// GetBroadcastMetrics returns the process-wide broadcast hub metrics.
func GetBroadcastMetrics() BroadcastMetrics {
	return BroadcastMetrics{
		ActiveClients:  int(broadcastActiveClients.Load()),
		DroppedClients: broadcastDroppedClients.Load(),
		LostFrames:     broadcastLostFrames.Load(),
	}
}

type broadcastMessage struct {
	id     string
	data   []byte
	record stream.Record
}

type broadcastClient struct {
	queue        chan broadcastMessage
	match        func(stream.Record) bool
	lastQueuedID string
	// lagged and reason are written by the hub under its lock before queue is
	// closed, so reading them after queue is closed is race-free (channel
	// close synchronizes with receive).
	lagged bool
	reason string
}

// Lagged reports whether the client was disconnected because its queue filled.
func (c *broadcastClient) Lagged() bool { return c.lagged }

// LagReason returns the terminal disconnect reason, if any.
func (c *broadcastClient) LagReason() string { return c.reason }

// LastDeliveredID returns the ID of the last record handed to this client
// before it was dropped or disconnected.
func (c *broadcastClient) LastDeliveredID() string { return c.lastQueuedID }

// broadcastHub serializes replay registration and live emission under one lock,
// so reconnecting cannot miss records between replay and subscription.
//
// History is kept in a fixed-size ring buffer: appending a record is O(1)
// regardless of the configured history capacity, rather than shifting the
// whole slice under the hub lock.
type broadcastHub struct {
	mu           sync.Mutex
	clients      map[*broadcastClient]struct{}
	ring         []broadcastMessage
	head         int
	count        int
	capacity     int
	maxClients   int
	clientBuffer int
	closed       bool
	drops        uint64
	lostFrames   uint64
}

func newBroadcastHub(capacity int) *broadcastHub {
	return newBroadcastHubWithOptions(capacity, defaultBroadcastMaxClients, defaultBroadcastClientQueue)
}

func newBroadcastHubWithOptions(capacity, maxClients, clientBuffer int) *broadcastHub {
	if maxClients < 0 {
		maxClients = 0
	}
	if clientBuffer <= 0 {
		clientBuffer = defaultBroadcastClientQueue
	}
	return &broadcastHub{
		clients:      make(map[*broadcastClient]struct{}),
		capacity:     capacity,
		maxClients:   maxClients,
		clientBuffer: clientBuffer,
	}
}

func recordMessage(r stream.Record) (broadcastMessage, error) {
	var b bytes.Buffer
	if err := NewNDJSON(&b, false).Emit(r); err != nil {
		return broadcastMessage{}, err
	}
	return broadcastMessage{id: r.ID, data: bytes.TrimSpace(b.Bytes()), record: r}, nil
}

// resizeRingLocked normalizes the ring to capacity, preserving the newest
// entries that still fit.
func (h *broadcastHub) resizeRingLocked() {
	if h.capacity <= 0 {
		h.ring = nil
		h.head = 0
		h.count = 0
		return
	}
	if len(h.ring) == h.capacity {
		return
	}
	old := make([]broadcastMessage, 0, h.count)
	if len(h.ring) > 0 {
		for i := 0; i < h.count; i++ {
			old = append(old, h.ring[(h.head+i)%len(h.ring)])
		}
	}
	if len(old) > h.capacity {
		old = old[len(old)-h.capacity:]
	}
	h.ring = make([]broadcastMessage, h.capacity)
	h.head = 0
	h.count = 0
	for _, m := range old {
		h.appendRingLocked(m)
	}
}

func (h *broadcastHub) appendRingLocked(m broadcastMessage) {
	if h.capacity <= 0 {
		return
	}
	if h.count == h.capacity {
		h.ring[h.head] = m
		h.head = (h.head + 1) % h.capacity
		return
	}
	h.ring[(h.head+h.count)%h.capacity] = m
	h.count++
}

func (h *broadcastHub) historySliceLocked() []broadcastMessage {
	h.resizeRingLocked()
	if h.count == 0 {
		return nil
	}
	out := make([]broadcastMessage, 0, h.count)
	for i := 0; i < h.count; i++ {
		out = append(out, h.ring[(h.head+i)%h.capacity])
	}
	return out
}

func (h *broadcastHub) emit(r stream.Record) error {
	m, err := recordMessage(r)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errBroadcastClosed
	}
	h.resizeRingLocked()
	if h.capacity > 0 {
		h.appendRingLocked(m)
	}
	for c := range h.clients {
		if c.match != nil && !c.match(r) {
			continue
		}
		select {
		case c.queue <- m:
			c.lastQueuedID = m.id
		default:
			// Slow consumer: record why it is being disconnected and the ID it
			// can resume from, then drop it.
			c.lagged = true
			c.reason = "lagged"
			close(c.queue)
			delete(h.clients, c)
			h.drops++
			h.lostFrames++
			broadcastActiveClients.Add(-1)
			broadcastDroppedClients.Add(1)
			broadcastLostFrames.Add(1)
		}
	}
	return nil
}

func (h *broadcastHub) subscribe(last string, match func(stream.Record) bool) (*broadcastClient, error) {
	c, _, err := h.resubscribe(nil, last, match)
	return c, err
}

// resubscribe atomically replaces old (if non-nil) with a new client positioned
// immediately after last in the replay history. If last is not found in history,
// old is left active and errReplayExpired is returned.
func (h *broadcastHub) resubscribe(old *broadcastClient, last string, match func(stream.Record) bool) (*broadcastClient, int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, 0, errBroadcastClosed
	}
	if old == nil && h.maxClients > 0 && len(h.clients) >= h.maxClients {
		return nil, 0, errTooManyClients
	}
	history := h.historySliceLocked()
	start := len(history)
	if last != "" {
		found := false
		for i, m := range history {
			if m.id == last {
				start = i + 1
				found = true
				break
			}
		}
		if !found {
			return nil, 0, errReplayExpired
		}
	}
	if old != nil {
		delete(h.clients, old)
		broadcastActiveClients.Add(-1)
	}
	buffer := h.clientBuffer
	if buffer <= 0 {
		buffer = defaultBroadcastClientQueue
	}
	c := &broadcastClient{
		queue: make(chan broadcastMessage, len(history)-start+buffer),
		match: match,
	}
	replayed := 0
	for _, m := range history[start:] {
		if match != nil && !match(m.record) {
			continue
		}
		c.queue <- m
		c.lastQueuedID = m.id
		replayed++
	}
	h.clients[c] = struct{}{}
	broadcastActiveClients.Add(1)
	return c, replayed, nil
}

func (h *broadcastHub) clientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func (h *broadcastHub) setMaxClients(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n < 0 {
		n = 0
	}
	h.maxClients = n
}

func (h *broadcastHub) setClientBuffer(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n <= 0 {
		n = defaultBroadcastClientQueue
	}
	h.clientBuffer = n
}

func (h *broadcastHub) setReplayCapacity(n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n < 0 {
		n = 0
	}
	h.capacity = n
	h.resizeRingLocked()
}

func (h *broadcastHub) metrics() BroadcastMetrics {
	h.mu.Lock()
	defer h.mu.Unlock()
	return BroadcastMetrics{
		ActiveClients:  len(h.clients),
		DroppedClients: h.drops,
		LostFrames:     h.lostFrames,
	}
}

func (h *broadcastHub) remove(c *broadcastClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.queue)
		broadcastActiveClients.Add(-1)
	}
}

func (h *broadcastHub) close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed {
		h.closed = true
		for c := range h.clients {
			close(c.queue)
			delete(h.clients, c)
			broadcastActiveClients.Add(-1)
		}
	}
	return nil
}
