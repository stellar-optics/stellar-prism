package sink

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// DefaultPubSubMaxOutstanding caps the number of in-flight asynchronous
// Pub/Sub publish calls before Emit flushes and waits for results.
const DefaultPubSubMaxOutstanding = 100

// DefaultPubSubTimeout bounds how long Flush waits for outstanding Pub/Sub
// publish results to settle.
const DefaultPubSubTimeout = 30 * time.Second

// PubSubOrdering selects how Pub/Sub message ordering keys are populated.
type PubSubOrdering string

const (
	// PubSubOrderingContract sets OrderingKey to the event's ContractID and
	// leaves OrderingKey empty for non-event records.
	PubSubOrderingContract PubSubOrdering = "contract"
	// PubSubOrderingNone disables ordering keys on all messages.
	PubSubOrderingNone PubSubOrdering = "none"
)

// PubSubOptions configures PubSubSink.
type PubSubOptions struct {
	// Decode controls whether XDR payloads are JSON-decoded or kept raw.
	Decode bool
	// Ordering selects the ordering key strategy ("contract" or "none").
	// Empty defaults to PubSubOrderingContract.
	Ordering PubSubOrdering
	// MaxOutstanding caps the number of outstanding publish results before
	// Emit flushes automatically. Zero or negative uses DefaultPubSubMaxOutstanding.
	MaxOutstanding int
	// Timeout bounds waiting on PublishResult.Get in Flush. Zero or negative
	// uses DefaultPubSubTimeout.
	Timeout time.Duration
}

// PubSubPublisher is the small seam used by PubSubSink; tests supply it so no
// Application Default Credentials or network connection is needed.
type PubSubPublisher interface {
	Publish(context.Context, *pubsub.Message) PublishResult
}

// PublishResult represents an in-flight asynchronous Pub/Sub publish call.
type PublishResult interface {
	Get(context.Context) (string, error)
}

type pubsubOrderingEnabler interface {
	SetEnableMessageOrdering(bool)
}

type pubsubPublishResumer interface {
	ResumePublish(string)
}

type pubsubStopper interface {
	Stop()
}

type pubsubAdapter struct{ publisher *pubsub.Publisher }
type pubsubResult struct{ result *pubsub.PublishResult }

func (a pubsubAdapter) Publish(ctx context.Context, m *pubsub.Message) PublishResult {
	return pubsubResult{a.publisher.Publish(ctx, m)}
}

func (a pubsubAdapter) SetEnableMessageOrdering(enabled bool) {
	a.publisher.EnableMessageOrdering = enabled
}

func (a pubsubAdapter) ResumePublish(orderingKey string) {
	a.publisher.ResumePublish(orderingKey)
}

func (a pubsubAdapter) Stop() {
	a.publisher.Stop()
}

func (r pubsubResult) Get(ctx context.Context) (string, error) { return r.result.Get(ctx) }

// AdaptPubSubPublisher wraps a *pubsub.Publisher for PubSubSink.
func AdaptPubSubPublisher(publisher *pubsub.Publisher) PubSubPublisher {
	return pubsubAdapter{publisher}
}

type pendingPublish struct {
	result      PublishResult
	orderingKey string
}

// PubSubSink publishes stream records to a Google Cloud Pub/Sub topic.
type PubSubSink struct {
	publisher      PubSubPublisher
	decode         bool
	ordering       PubSubOrdering
	maxOutstanding int
	timeout        time.Duration

	mu        sync.Mutex
	pending   []pendingPublish
	lifecycle closeOnce
}

var _ stream.BatchSink = (*PubSubSink)(nil)

// NewPubSubSink creates a PubSubSink with default ordering ("contract"),
// bounded async batching, and default timeout.
func NewPubSubSink(publisher PubSubPublisher, decode bool) (*PubSubSink, error) {
	return NewPubSubSinkWithOptions(publisher, PubSubOptions{Decode: decode})
}

// NewPubSubSinkWithOptions creates a PubSubSink with explicit options.
func NewPubSubSinkWithOptions(publisher PubSubPublisher, opts PubSubOptions) (*PubSubSink, error) {
	if publisher == nil {
		return nil, fmt.Errorf("pubsub: publisher is required")
	}
	ordering := PubSubOrdering(strings.ToLower(strings.TrimSpace(string(opts.Ordering))))
	if ordering == "" {
		ordering = PubSubOrderingContract
	}
	switch ordering {
	case PubSubOrderingContract, PubSubOrderingNone:
	default:
		return nil, fmt.Errorf("pubsub: invalid ordering %q: want %q or %q", opts.Ordering, PubSubOrderingContract, PubSubOrderingNone)
	}
	maxOutstanding := opts.MaxOutstanding
	if maxOutstanding <= 0 {
		maxOutstanding = DefaultPubSubMaxOutstanding
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultPubSubTimeout
	}

	if enabler, ok := publisher.(pubsubOrderingEnabler); ok {
		enabler.SetEnableMessageOrdering(ordering == PubSubOrderingContract)
	}

	return &PubSubSink{
		publisher:      publisher,
		decode:         opts.Decode,
		ordering:       ordering,
		maxOutstanding: maxOutstanding,
		timeout:        timeout,
		pending:        make([]pendingPublish, 0, maxOutstanding),
	}, nil
}

// Emit enqueues a record asynchronously on the Pub/Sub publisher and flushes
// when the number of outstanding results reaches the configured bound.
func (s *PubSubSink) Emit(r stream.Record) error {
	if err := s.lifecycle.checkOpen("pubsub"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.emitLocked(r)
}

// EmitBatch implements stream.BatchSink by publishing all records
// asynchronously in bounded chunks and collecting their results.
func (s *PubSubSink) EmitBatch(records []stream.Record) error {
	if err := s.lifecycle.checkOpen("pubsub"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range records {
		if err := s.emitLocked(r); err != nil {
			return err
		}
	}
	return s.flushLocked()
}

func (s *PubSubSink) emitLocked(r stream.Record) error {
	b, err := MarshalRecord(r, s.decode)
	if err != nil {
		return fmt.Errorf("pubsub: marshal record: %w", err)
	}
	ordering := ""
	if s.ordering == PubSubOrderingContract && r.Event != nil && r.Event.ContractID != "" {
		ordering = r.Event.ContractID
	}
	res := s.publisher.Publish(context.Background(), &pubsub.Message{
		Data:        b,
		OrderingKey: ordering,
		Attributes:  map[string]string{"record_id": r.ID, "kind": string(r.Kind)},
	})
	s.pending = append(s.pending, pendingPublish{result: res, orderingKey: ordering})
	if len(s.pending) >= s.maxOutstanding {
		return s.flushLocked()
	}
	return nil
}

// Flush waits for all outstanding Pub/Sub publish calls to finish, resuming any
// ordering keys that failed so subsequent records for those keys can publish.
func (s *PubSubSink) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

func (s *PubSubSink) flushLocked() error {
	if len(s.pending) == 0 {
		return nil
	}
	pending := s.pending
	s.pending = make([]pendingPublish, 0, s.maxOutstanding)

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	var firstErr error
	var resumed map[string]struct{}
	resumer, canResume := s.publisher.(pubsubPublishResumer)

	for _, p := range pending {
		if _, err := p.result.Get(ctx); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("pubsub: publish: %w", err)
			}
			if p.orderingKey != "" && canResume {
				if resumed == nil {
					resumed = make(map[string]struct{})
				}
				if _, already := resumed[p.orderingKey]; !already {
					resumer.ResumePublish(p.orderingKey)
					resumed[p.orderingKey] = struct{}{}
				}
			}
		}
	}
	return firstErr
}

// Close flushes pending publishes and stops the underlying publisher. A
// second Close is a no-op.
func (s *PubSubSink) Close() error {
	if !s.lifecycle.markClosed() {
		return nil
	}
	err := s.Flush()
	if stopper, ok := s.publisher.(pubsubStopper); ok {
		stopper.Stop()
	}
	return errors.Join(err)
}
