package sink_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/sink/sinktest"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

type fakeEventHubSender struct {
	mu       sync.Mutex
	batches  [][]sink.EventHubEvent
	attempts int
	failFn   func(attempt int) error
}

func (f *fakeEventHubSender) SendEvents(ctx context.Context, events []sink.EventHubEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.failFn != nil {
		if err := f.failFn(f.attempts); err != nil {
			return err
		}
	}
	f.batches = append(f.batches, append([]sink.EventHubEvent(nil), events...))
	return nil
}

func (f *fakeEventHubSender) Close(context.Context) error { return nil }

type fakeServiceBusSender struct {
	mu       sync.Mutex
	batches  [][]sink.ServiceBusMessage
	attempts int
	failFn   func(attempt int) error
}

func (f *fakeServiceBusSender) SendMessages(ctx context.Context, messages []sink.ServiceBusMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts++
	if f.failFn != nil {
		if err := f.failFn(f.attempts); err != nil {
			return err
		}
	}
	f.batches = append(f.batches, append([]sink.ServiceBusMessage(nil), messages...))
	return nil
}

func (f *fakeServiceBusSender) Close(context.Context) error { return nil }

func TestAzureEventHubsDeliveryAndBatching(t *testing.T) {
	t.Parallel()
	sender := &fakeEventHubSender{}
	s, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{
		Sender:       sender,
		EventHubName: "events",
		BatchSize:    2,
	})
	if err != nil {
		t.Fatalf("NewAzureEventHubsSink() error = %v", err)
	}
	records := sinktest.Records()
	if err := s.EmitBatch(records); err != nil {
		t.Fatalf("EmitBatch() error = %v", err)
	}
	if len(sender.batches) != 2 {
		t.Fatalf("batches = %d, want 2", len(sender.batches))
	}
	if len(sender.batches[0]) != 2 || len(sender.batches[1]) != 1 {
		t.Fatalf("batch sizes = %d,%d, want 2,1", len(sender.batches[0]), len(sender.batches[1]))
	}
	first := sender.batches[0][0]
	if first.RecordID != records[0].ID || first.Kind != string(records[0].Kind) || first.Ledger != 100 {
		t.Errorf("first event metadata = %+v", first)
	}
	if len(first.Body) == 0 {
		t.Error("event body is empty")
	}
}

func TestAzureEventHubsRetriesTransientAndStopsPermanent(t *testing.T) {
	t.Parallel()
	sender := &fakeEventHubSender{failFn: func(attempt int) error {
		if attempt < 3 {
			return &azcore.ResponseError{StatusCode: 503}
		}
		return nil
	}}
	var delays []time.Duration
	s, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{
		Sender:         sender,
		EventHubName:   "events",
		MaxRetries:     3,
		InitialBackoff: 10 * time.Millisecond,
		Sleep:          func(d time.Duration) { delays = append(delays, d) },
	})
	if err != nil {
		t.Fatalf("NewAzureEventHubsSink() error = %v", err)
	}
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() after retries error = %v", err)
	}
	if sender.attempts != 3 {
		t.Errorf("attempts = %d, want 3", sender.attempts)
	}
	if len(delays) != 2 || delays[0] != 10*time.Millisecond || delays[1] != 20*time.Millisecond {
		t.Errorf("delays = %v, want [10ms 20ms]", delays)
	}

	authSender := &fakeEventHubSender{failFn: func(int) error {
		return &azcore.ResponseError{StatusCode: 401}
	}}
	s2, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{
		Sender:       authSender,
		EventHubName: "events",
		MaxRetries:   3,
		Sleep:        func(time.Duration) {},
	})
	if err != nil {
		t.Fatalf("NewAzureEventHubsSink() error = %v", err)
	}
	if err := s2.Emit(eventRecord()); err == nil {
		t.Fatal("Emit() with authentication failure returned nil, want an error")
	}
	if authSender.attempts != 1 {
		t.Errorf("attempts for permanent 401 = %d, want 1", authSender.attempts)
	}
}

func TestAzureTransientNetworkErrorRetries(t *testing.T) {
	t.Parallel()
	sender := &fakeEventHubSender{failFn: func(attempt int) error {
		if attempt == 1 {
			return &net.OpError{Op: "dial", Net: "tcp", Err: temporaryError{}}
		}
		return nil
	}}
	s, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{
		Sender:       sender,
		EventHubName: "events",
		Sleep:        func(time.Duration) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Emit(eventRecord()); err != nil {
		t.Fatalf("Emit() error = %v", err)
	}
	if sender.attempts != 2 {
		t.Errorf("attempts = %d, want 2", sender.attempts)
	}
}

type temporaryError struct{}

func (temporaryError) Error() string   { return "transient" }
func (temporaryError) Timeout() bool   { return true }
func (temporaryError) Temporary() bool { return true }

func TestAzureContextCancellation(t *testing.T) {
	t.Parallel()
	sender := &fakeEventHubSender{}
	eh, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{Sender: sender, EventHubName: "events"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eh.EmitContext(ctx, eventRecord()); !errors.Is(err, context.Canceled) {
		t.Fatalf("EmitContext(cancelled) error = %v, want context.Canceled", err)
	}
	if sender.attempts != 0 {
		t.Error("cancelled event hubs send still called the sender")
	}

	sbSender := &fakeServiceBusSender{}
	sb, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Sender: sbSender, Queue: "events"})
	if err != nil {
		t.Fatal(err)
	}
	if err := sb.EmitContext(ctx, eventRecord()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Service Bus EmitContext(cancelled) error = %v, want context.Canceled", err)
	}
}

func TestAzureServiceBusQueueAndTopicConfig(t *testing.T) {
	t.Parallel()
	sender := &fakeServiceBusSender{}
	q, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Sender: sender, Queue: "work"})
	if err != nil {
		t.Fatalf("queue config error = %v", err)
	}
	if q.Entity() != "work" {
		t.Errorf("Entity() = %q, want work", q.Entity())
	}
	tp, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Sender: sender, Topic: "events"})
	if err != nil {
		t.Fatalf("topic config error = %v", err)
	}
	if tp.Entity() != "events" {
		t.Errorf("Entity() = %q, want events", tp.Entity())
	}
	if _, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Queue: "q", Topic: "t"}); err == nil {
		t.Fatal("queue+topic config error = nil, want validation failure")
	}
	if _, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{}); err == nil {
		t.Fatal("empty queue/topic config error = nil, want validation failure")
	}
}

func TestAzureServiceBusDeliveryRetryAndPermanentError(t *testing.T) {
	t.Parallel()
	sender := &fakeServiceBusSender{failFn: func(attempt int) error {
		if attempt == 1 {
			return &azcore.ResponseError{StatusCode: 429}
		}
		return nil
	}}
	var delays []time.Duration
	s, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{
		Sender:         sender,
		Queue:          "work",
		BatchSize:      2,
		InitialBackoff: 5 * time.Millisecond,
		Sleep:          func(d time.Duration) { delays = append(delays, d) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EmitBatch(sinktest.Records()); err != nil {
		t.Fatalf("EmitBatch() error = %v", err)
	}
	if len(delays) != 1 || delays[0] != 5*time.Millisecond {
		t.Errorf("delays = %v, want [5ms]", delays)
	}
	if len(sender.batches) != 2 {
		t.Errorf("successful batches = %d, want 2", len(sender.batches))
	}
	if sender.batches[0][0].MessageID == "" {
		t.Error("message ID is empty")
	}

	perm := &fakeServiceBusSender{failFn: func(int) error { return &azcore.ResponseError{StatusCode: 403} }}
	ps, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{
		Sender: perm, Topic: "events", Sleep: func(time.Duration) {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.Emit(eventRecord()); err == nil {
		t.Fatal("Emit() with 403 returned nil, want error")
	}
	if perm.attempts != 1 {
		t.Errorf("attempts = %d, want 1 for permanent error", perm.attempts)
	}
}

func TestAzureConfigValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		new  func() error
	}{
		{name: "eh missing namespace", new: func() error {
			_, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{EventHubName: "events"})
			return err
		}},
		{name: "eh missing hub", new: func() error {
			_, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{Auth: sink.AzureAuthOptions{ConnectionString: "Endpoint=sb://x/;SharedAccessKeyName=k;SharedAccessKey=v"}})
			return err
		}},
		{name: "eh negative batch", new: func() error {
			_, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{Sender: &fakeEventHubSender{}, EventHubName: "events", BatchSize: -1})
			return err
		}},
		{name: "sb missing auth", new: func() error {
			_, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Queue: "q"})
			return err
		}},
		{name: "sb negative timeout", new: func() error {
			_, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{Sender: &fakeServiceBusSender{}, Queue: "q", Timeout: -time.Second})
			return err
		}},
		{name: "partial service principal", new: func() error {
			_, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{EventHubName: "events", Auth: sink.AzureAuthOptions{Namespace: "ns.servicebus.windows.net", TenantID: "t"}})
			return err
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.new(); err == nil {
				t.Fatal("constructor error = nil, want validation failure")
			}
		})
	}
}

func TestAzureSinksConformance(t *testing.T) {
	sinktest.Run(t, func(t *testing.T) stream.Sink {
		s, err := sink.NewAzureEventHubsSink(context.Background(), sink.AzureEventHubsConfig{
			Sender:       &fakeEventHubSender{},
			EventHubName: "events",
		})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
	sinktest.Run(t, func(t *testing.T) stream.Sink {
		s, err := sink.NewAzureServiceBusSink(context.Background(), sink.AzureServiceBusConfig{
			Sender: &fakeServiceBusSender{},
			Queue:  "work",
		})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
}
