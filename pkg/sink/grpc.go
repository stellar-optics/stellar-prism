package sink

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
	prismpb "github.com/stellar-optics/stellar-prism/proto"
)

const grpcReplayCapacity = 1024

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
	mu      sync.Mutex
	next    uint64
	events  map[uint64]chan stream.Record
	ledgers map[uint64]chan stream.Record
	history []stream.Record
}

func NewGRPCSink() *GRPCSink {
	return &GRPCSink{events: map[uint64]chan stream.Record{}, ledgers: map[uint64]chan stream.Record{}}
}
func (s *GRPCSink) Emit(r stream.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var clients map[uint64]chan stream.Record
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
	default:
		return nil
	}
	for _, ch := range clients {
		select {
		case ch <- r:
		default:
		}
	}
	return nil
}
func (*GRPCSink) Flush() error { return nil }
func (s *GRPCSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, set := range []map[uint64]chan stream.Record{s.events, s.ledgers} {
		for id, ch := range set {
			close(ch)
			delete(set, id)
		}
	}
	return nil
}
func (s *GRPCSink) subscribe(set map[uint64]chan stream.Record) (uint64, <-chan stream.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.next
	s.next++
	ch := make(chan stream.Record, 128)
	set[id] = ch
	return id, ch
}
func (s *GRPCSink) remove(set map[uint64]chan stream.Record, id uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ch := set[id]; ch != nil {
		delete(set, id)
		close(ch)
	}
}

// subscribeEventsWithReplay registers an event subscriber and returns the
// historical records that follow afterID. Registration and replay snapshot
// happen under one lock, so no record is missed between the two.
func (s *GRPCSink) subscribeEventsWithReplay(afterID string) (uint64, <-chan stream.Record, []stream.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := len(s.history)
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
	ch := make(chan stream.Record, 128)
	s.events[id] = ch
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
	filter, err := compileEventFilter(req)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	fromLedger := req.GetFromLedger()
	afterID := req.GetAfterId()
	id, ch, replay, err := s.subscribeEventsWithReplay(afterID)
	if err != nil {
		return err
	}
	defer s.remove(s.events, id)
	// If from_ledger is set and there's no after_id, use from_ledger as the resume point.
	if fromLedger > 0 && afterID == "" {
		// Find the first history record with ledger >= fromLedger
		s.mu.Lock()
		start := len(s.history)
		for i, r := range s.history {
			if r.Sequence >= fromLedger {
				start = i
				break
			}
		}
		// If from_ledger is older than the buffer, return OutOfRange
		if start == len(s.history) {
			// All history is below from_ledger; check if buffer has anything
			if len(s.history) > 0 && s.history[len(s.history)-1].Sequence < fromLedger {
				s.mu.Unlock()
				return status.Error(codes.OutOfRange, fmt.Sprintf("from_ledger %d is older than the oldest buffered ledger %d", fromLedger, s.history[len(s.history)-1].Sequence))
			}
		} else {
			replay = append([]stream.Record{}, s.history[start:]...)
		}
		s.mu.Unlock()
	}
	send := func(r stream.Record) error {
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
				return nil
			}
			if err := send(r); err != nil {
				return err
			}
		}
	}
}

func (s *GRPCSink) StreamLedgers(req *prismpb.LedgerRequest, out prismpb.PrismStream_StreamLedgersServer) error {
	fromLedger := req.GetFromLedger()
	if fromLedger > 0 {
		s.mu.Lock()
		oldestAvailable := uint32(0)
		if len(s.history) > 0 {
			oldestAvailable = s.history[0].Sequence
		}
		s.mu.Unlock()
		if oldestAvailable > 0 && fromLedger < oldestAvailable {
			return status.Error(codes.OutOfRange, fmt.Sprintf("from_ledger %d is older than the oldest available ledger %d", fromLedger, oldestAvailable))
		}
	}
	id, ch := s.subscribe(s.ledgers)
	defer s.remove(s.ledgers, id)
	for {
		select {
		case <-out.Context().Done():
			return out.Context().Err()
		case r, ok := <-ch:
			if !ok {
				return nil
			}
			if fromLedger > 0 && r.Sequence < fromLedger {
				// Skip ledgers below from_ledger; they are already past.
				continue
			}
			b, e := MarshalRecord(r, false)
			if e != nil {
				return fmt.Errorf("grpc: marshal record: %w", e)
			}
			if e = out.Send(&prismpb.LedgerResponse{Id: r.ID, Ledger: r.Sequence, ClosedAtUnixMs: r.Time.UnixMilli(), RecordJson: b}); e != nil {
				return e
			}
		}
	}
}

var _ context.Context

// ErrOutOfRange is returned when a subscriber's from_ledger is older than
// the buffered replay ring. The message includes the oldest available ledger.
var ErrOutOfRange = fmt.Errorf("out of range: from_ledger is older than the replay buffer")
