package sink

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

const grpcReplayCapacity = 1024

// DefaultGRPCQueueSize is the default per-subscriber buffer size.
const DefaultGRPCQueueSize = 128

// GRPCSlowClientPolicy describes what happens when a subscriber's queue is full.
type GRPCSlowClientPolicy string

const (
	// GRPCSlowClientDrop drops the record for that subscriber and counts it.
	GRPCSlowClientDrop GRPCSlowClientPolicy = "drop"
	// GRPCSlowClientDisconnect closes the stream with ResourceExhausted.
	GRPCSlowClientDisconnect GRPCSlowClientPolicy = "disconnect"
)

// GRPCSinkOptions configures a GRPCSink.
type GRPCSinkOptions struct {
	// QueueSize is the per-subscriber buffer size. Zero uses the default.
	QueueSize int
	// SlowClientPolicy is "drop" or "disconnect". Empty uses disconnect.
	SlowClientPolicy string
}

// grpcSubscriber tracks per-subscriber state.
type grpcSubscriber struct {
	ch            chan stream.Record
	dropped       atomic.Uint64
	disconnect    atomic.Bool
	disconnectErr error
	mu            sync.Mutex
}

// GRPCSink is both a stream sink and the generated PrismStream service. Each
// subscriber has a bounded queue; a slow disconnected client is never allowed
// to stall the tailer. A bounded replay window lets reconnecting clients
// resume after a record ID with after_id.
//
// Client integration (Go and Python examples, filtering, delivery semantics)
// is documented in docs/integration/grpc_streaming.md; the wire contract is
// proto/prism.proto.
type GRPCSink struct {
	prismpb.UnimplementedPrismStreamServer
	lifecycle closeOnce
	mu        sync.Mutex
	next      uint64
	events    map[uint64]*grpcSubscriber
	ledgers   map[uint64]*grpcSubscriber
	history   []stream.Record
	// ledgerHistory is the bounded replay ring for StreamLedgers.
	ledgerHistory []stream.Record
	queueSize     int
	policy        GRPCSlowClientPolicy
	droppedTotal  atomic.Uint64
	auth          *Authenticator
	health        *health.Server
}

var grpcHealthServices = []string{
	"",
	"prism.v1.PrismStream",
}

// SetHealthServer attaches a gRPC health server whose serving status tracks
// the sink's lifecycle.
func (s *GRPCSink) SetHealthServer(h *health.Server) {
	s.mu.Lock()
	s.health = h
	s.mu.Unlock()
	s.SetServing(true)
}

// SetServing updates the attached gRPC health server status for all prism
// services.
func (s *GRPCSink) SetServing(serving bool) {
	s.mu.Lock()
	h := s.health
	s.mu.Unlock()
	if h == nil {
		return
	}
	st := grpc_health_v1.HealthCheckResponse_NOT_SERVING
	if serving {
		st = grpc_health_v1.HealthCheckResponse_SERVING
	}
	for _, svc := range grpcHealthServices {
		h.SetServingStatus(svc, st)
	}
}

func NewGRPCSink() *GRPCSink {
	return NewGRPCSinkWithOptions(GRPCSinkOptions{})
}

func NewGRPCSinkWithOptions(opts GRPCSinkOptions) *GRPCSink {
	queueSize := opts.QueueSize
	if queueSize <= 0 {
		queueSize = DefaultGRPCQueueSize
	}
	policy := GRPCSlowClientPolicy(opts.SlowClientPolicy)
	if policy == "" {
		policy = GRPCSlowClientDisconnect
	}
	return &GRPCSink{
		events:    map[uint64]*grpcSubscriber{},
		ledgers:   map[uint64]*grpcSubscriber{},
		queueSize: queueSize,
		policy:    policy,
	}
}

// SetAuthenticator configures optional scope enforcement and metrics.
func (s *GRPCSink) SetAuthenticator(auth *Authenticator) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.auth = auth
}

// SetQueueSize sets the per-subscriber buffer size. Must be called before
// any subscriptions are created.
func (s *GRPCSink) SetQueueSize(size int) {
	if size <= 0 {
		size = DefaultGRPCQueueSize
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queueSize = size
}

// SetSlowClientPolicy sets the policy for slow clients.
func (s *GRPCSink) SetSlowClientPolicy(policy string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if policy == "drop" {
		s.policy = GRPCSlowClientDrop
	} else {
		s.policy = GRPCSlowClientDisconnect
	}
}

// SlowClientPolicy returns the current slow client policy.
func (s *GRPCSink) SlowClientPolicy() GRPCSlowClientPolicy {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.policy
}

// QueueSize returns the per-subscriber buffer size.
func (s *GRPCSink) QueueSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queueSize <= 0 {
		return DefaultGRPCQueueSize
	}
	return s.queueSize
}

func (s *GRPCSink) queueSizeLocked() int {
	if s.queueSize <= 0 {
		return DefaultGRPCQueueSize
	}
	return s.queueSize
}

func (s *GRPCSink) Emit(r stream.Record) error {
	if err := s.lifecycle.checkOpen("grpc"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var clients map[uint64]*grpcSubscriber
	switch r.Kind {
	case stream.KindEvent:
		clients = s.events
		if len(s.history) == grpcReplayCapacity {
			copy(s.history, s.history[1:])
			s.history[len(s.history)-1] = r
		} else {
			s.history = append(s.history, r)
		}
	case stream.KindLedger:
		clients = s.ledgers
		if len(s.ledgerHistory) == grpcReplayCapacity {
			copy(s.ledgerHistory, s.ledgerHistory[1:])
			s.ledgerHistory[len(s.ledgerHistory)-1] = r
		} else {
			s.ledgerHistory = append(s.ledgerHistory, r)
		}
	default:
		return nil
	}
	for id, sub := range clients {
		if sub.disconnect.Load() {
			continue
		}
		select {
		case sub.ch <- r:
		default:
			// Queue is full.
			s.droppedTotal.Add(1)
			sub.dropped.Add(1)
			if s.policy == GRPCSlowClientDisconnect {
				sub.disconnect.Store(true)
				sub.disconnectErr = status.Error(codes.ResourceExhausted, "subscriber queue full")
				close(sub.ch)
				delete(clients, id)
			}
		}
	}
	return nil
}

func (*GRPCSink) Flush() error { return nil }

func (s *GRPCSink) Close() error {
	if !s.lifecycle.markClosed() {
		return nil
	}
	s.mu.Lock()
	h := s.health
	for _, set := range []map[uint64]*grpcSubscriber{s.events, s.ledgers} {
		for id, sub := range set {
			if !sub.disconnect.Load() {
				close(sub.ch)
			}
			delete(set, id)
		}
	}
	s.mu.Unlock()
	if h != nil {
		for _, svc := range grpcHealthServices {
			h.SetServingStatus(svc, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		}
	}
	return nil
}

func (s *GRPCSink) subscribe(set map[uint64]*grpcSubscriber) (uint64, <-chan stream.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.next
	s.next++
	qs := s.queueSizeLocked()
	ch := make(chan stream.Record, qs)
	set[id] = &grpcSubscriber{ch: ch}
	return id, ch
}

func (s *GRPCSink) remove(set map[uint64]*grpcSubscriber, id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sub := set[id]; sub != nil {
		delete(set, id)
	}
}

// subscribeEventsWithReplay registers an event subscriber and returns the
// historical records that follow afterID, or, when afterID is empty and
// fromLedger is set, the buffered records at or after that ledger. Registration
// and replay snapshot happen under one lock, so no record is missed between the
// two.
//
// A fromLedger older than the oldest buffered record fails with OutOfRange,
// naming the oldest ledger still available. A fromLedger newer than everything
// buffered replays nothing and the stream simply continues live.
func (s *GRPCSink) subscribeEventsWithReplay(afterID string, fromLedger uint32) (uint64, <-chan stream.Record, []stream.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := len(s.history)
	if afterID == "" && fromLedger > 0 && len(s.history) > 0 {
		oldest := s.history[0].Sequence
		if fromLedger < oldest {
			return 0, nil, nil, status.Errorf(codes.OutOfRange, "from_ledger %d is older than the oldest buffered ledger %d", fromLedger, oldest)
		}
		for i, r := range s.history {
			if r.Sequence >= fromLedger {
				start = i
				break
			}
		}
	}
	if afterID != "" {
		found := false
		for i, r := range s.history {
			if r.ID == afterID {
				start = i + 1
				found = true
				break
			}
		}
		if !found {
			return 0, nil, nil, status.Error(codes.FailedPrecondition, "after_id is not in the replay history")
		}
	}
	id := s.next
	s.next++
	qs := s.queueSizeLocked()
	ch := make(chan stream.Record, qs)
	sub := &grpcSubscriber{ch: ch}
	s.events[id] = sub
	replay := append([]stream.Record(nil), s.history[start:]...)
	return id, ch, replay, nil
}

// grpcEventFilter is the compiled per-subscription filter.
type grpcEventFilter struct {
	contracts map[string]struct{}
	topics    *stream.TopicPatternMatcher
	expr      stream.ExpressionFilter
	types     map[string]struct{}
}

func compileEventFilter(req *prismpb.EventRequest) (*grpcEventFilter, error) {
	f := &grpcEventFilter{}
	contracts := map[string]struct{}{}
	if id := strings.TrimSpace(req.GetContractId()); id != "" {
		contracts[id] = struct{}{}
	}
	for _, id := range req.GetContractIds() {
		if id = strings.TrimSpace(id); id != "" {
			contracts[id] = struct{}{}
		}
	}
	if len(contracts) > 0 {
		f.contracts = contracts
	}
	if len(req.GetEventTypes()) > 0 {
		types := map[string]struct{}{}
		for _, t := range req.GetEventTypes() {
			t = strings.ToLower(strings.TrimSpace(t))
			switch t {
			case "contract", "system", "diagnostic":
				types[t] = struct{}{}
			default:
				return nil, fmt.Errorf("invalid event type %q: want contract, system or diagnostic", t)
			}
		}
		f.types = types
	}
	if len(req.GetTopicPatterns()) > 0 {
		matcher, err := stream.CompileTopicPatternMatcher(req.GetTopicPatterns())
		if err != nil {
			return nil, err
		}
		f.topics = matcher
	}
	if expr := strings.TrimSpace(req.GetFilterExpr()); expr != "" {
		compiled, err := stream.CompileExpression(expr)
		if err != nil {
			return nil, err
		}
		f.expr = compiled
	}
	return f, nil
}

func (f *grpcEventFilter) match(r stream.Record) (bool, error) {
	if f.contracts != nil {
		if r.Event == nil {
			return false, nil
		}
		if _, ok := f.contracts[r.Event.ContractID]; !ok {
			return false, nil
		}
	}
	if f.types != nil {
		if r.Event == nil {
			return false, nil
		}
		if _, ok := f.types[strings.ToLower(r.Event.Type)]; !ok {
			return false, nil
		}
	}
	if f.topics != nil {
		if r.Event == nil || !f.topics.MatchesXDR(r.Event.TopicXDR) {
			return false, nil
		}
	}
	if f.expr != nil {
		return f.expr.Match(r)
	}
	return true, nil
}

func (s *GRPCSink) StreamEvents(req *prismpb.EventRequest, out prismpb.PrismStream_StreamEventsServer) error {
	principal := PrincipalFromContext(out.Context())
	filter, err := compileEventFilter(req)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if principal != nil {
		for contract := range filter.contracts {
			if !principal.AllowContract(contract) {
				s.recordForbidden(principal.ClientID)
				return status.Error(codes.PermissionDenied, "contract outside token scope")
			}
		}
		for _, topic := range req.GetTopicPatterns() {
			if !principal.AllowTopic(strings.TrimSpace(topic)) {
				s.recordForbidden(principal.ClientID)
				return status.Error(codes.PermissionDenied, "topic outside token scope")
			}
		}
	}
	id, ch, replay, err := s.subscribeEventsWithReplay(req.GetAfterId(), req.GetFromLedger())
	if err != nil {
		return err
	}
	// Find the subscriber.
	s.mu.Lock()
	sub := s.events[id]
	s.mu.Unlock()
	defer s.remove(s.events, id)
	send := func(r stream.Record) error {
		if principal != nil && !principal.AllowRecord(r) {
			return nil
		}
		matched, err := filter.match(r)
		if err != nil {
			return status.Error(codes.Internal, err.Error())
		}
		if !matched {
			return nil
		}
		b, e := MarshalRecord(r, false)
		if e != nil {
			return e
		}
		resp := &prismpb.EventResponse{Id: r.ID, Ledger: r.Sequence, ClosedAtUnixMs: r.Time.UnixMilli(), RecordJson: b}
		if r.Event != nil {
			resp.TxHash = r.Event.TxHash
			resp.ContractId = r.Event.ContractID
			resp.TopicsXdr = append([]string(nil), r.Event.TopicXDR...)
			resp.ValueXdr = r.Event.ValueXDR
		}
		return out.Send(resp)
	}
	for _, r := range replay {
		if err := send(r); err != nil {
			return err
		}
	}
	for {
		select {
		case <-out.Context().Done():
			return out.Context().Err()
		case r, ok := <-ch:
			if !ok {
				// Check if disconnected due to slow client.
				if sub != nil && sub.disconnect.Load() {
					return status.Error(codes.ResourceExhausted, "subscriber queue full")
				}
				return nil
			}
			if err := send(r); err != nil {
				return err
			}
		}
	}
}

// subscribeLedgersWithReplay registers a ledger subscriber and returns the
// buffered ledger records at or after fromLedger. Registration and the replay
// snapshot happen under one lock, so nothing is missed or repeated at the
// seam. A fromLedger older than the oldest buffered ledger fails with
// OutOfRange; one newer than everything buffered replays nothing and the
// stream continues live.
func (s *GRPCSink) subscribeLedgersWithReplay(fromLedger uint32) (uint64, <-chan stream.Record, []stream.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := len(s.ledgerHistory)
	if fromLedger > 0 && len(s.ledgerHistory) > 0 {
		oldest := s.ledgerHistory[0].Sequence
		if fromLedger < oldest {
			return 0, nil, nil, status.Errorf(codes.OutOfRange, "from_ledger %d is older than the oldest buffered ledger %d", fromLedger, oldest)
		}
		for i, r := range s.ledgerHistory {
			if r.Sequence >= fromLedger {
				start = i
				break
			}
		}
	}
	id := s.next
	s.next++
	qs := s.queueSizeLocked()
	ch := make(chan stream.Record, qs)
	sub := &grpcSubscriber{ch: ch}
	s.ledgers[id] = sub
	return id, ch, append([]stream.Record(nil), s.ledgerHistory[start:]...), nil
}

func (s *GRPCSink) recordForbidden(clientID string) {
	s.mu.Lock()
	auth := s.auth
	s.mu.Unlock()
	if auth != nil {
		auth.RecordForbidden(clientID, "grpc")
	}
}

func (s *GRPCSink) StreamLedgers(req *prismpb.LedgerRequest, out prismpb.PrismStream_StreamLedgersServer) error {
	if principal := PrincipalFromContext(out.Context()); principal != nil && (len(principal.AllowedContracts) > 0 || len(principal.AllowedTopics) > 0) {
		s.recordForbidden(principal.ClientID)
		return status.Error(codes.PermissionDenied, "scoped token cannot stream all ledgers")
	}
	id, ch, replay, err := s.subscribeLedgersWithReplay(req.GetFromLedger())
	if err != nil {
		return err
	}
	s.mu.Lock()
	sub := s.ledgers[id]
	s.mu.Unlock()
	defer s.remove(s.ledgers, id)
	sendLedger := func(r stream.Record) error {
		b, e := MarshalRecord(r, false)
		if e != nil {
			return fmt.Errorf("grpc: marshal record: %w", e)
		}
		return out.Send(&prismpb.LedgerResponse{Id: r.ID, Ledger: r.Sequence, ClosedAtUnixMs: r.Time.UnixMilli(), RecordJson: b})
	}
	for _, r := range replay {
		if e := sendLedger(r); e != nil {
			return e
		}
	}
	for {
		select {
		case <-out.Context().Done():
			return out.Context().Err()
		case r, ok := <-ch:
			if !ok {
				if sub != nil && sub.disconnect.Load() {
					return status.Error(codes.ResourceExhausted, "subscriber queue full")
				}
				return nil
			}
			if e := sendLedger(r); e != nil {
				return e
			}
		}
	}
}

// DroppedRecords returns the total number of records dropped across all
// subscribers.
func (s *GRPCSink) DroppedRecords() uint64 {
	return s.droppedTotal.Load()
}

// Dropped returns the total number of records dropped. Alias for
// DroppedRecords.
func (s *GRPCSink) Dropped() uint64 {
	return s.DroppedRecords()
}

// DropCount returns the total number of records dropped. Alias for
// DroppedRecords.
func (s *GRPCSink) DropCount() uint64 {
	return s.DroppedRecords()
}

// SubscriberDropped returns the number of records dropped for the subscriber
// with the given id. Returns 0 if the subscriber is not found.
func (s *GRPCSink) SubscriberDropped(id uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, set := range []map[uint64]*grpcSubscriber{s.events, s.ledgers} {
		if sub, ok := set[id]; ok {
			return sub.dropped.Load()
		}
	}
	return 0
}

var _ context.Context
