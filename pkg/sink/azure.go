package sink

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	azeventhubs "github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/v2"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// Defaults for the Azure Event Hubs and Service Bus sinks.
const (
	// DefaultAzureBatchSize is the maximum number of records sent in one
	// Event Hubs or Service Bus batch call.
	DefaultAzureBatchSize = 50
	// DefaultAzureTimeout bounds one send attempt.
	DefaultAzureTimeout = 30 * time.Second
	// DefaultAzureMaxRetries is how many times a transient failure is retried.
	DefaultAzureMaxRetries = 3
	// DefaultAzureInitialBackoff is the wait before the first retry.
	DefaultAzureInitialBackoff = 200 * time.Millisecond
	// DefaultAzureMaxBackoff caps one retry wait.
	DefaultAzureMaxBackoff = 5 * time.Second
)

// ErrAzureClosed is returned by Emit once an Azure sink has been closed.
var ErrAzureClosed = errors.New("azure: sink is closed")

// AzureAuthOptions selects how an Azure sink authenticates.
//
// Exactly one authentication mode is used:
//   - ConnectionString uses SAS (a namespace or entity connection string with
//     SharedAccessKeyName/SharedAccessKey or SharedAccessSignature).
//   - Otherwise Entra ID is used. Credential may supply a ready-made
//     azcore.TokenCredential, ClientID/ClientSecret/TenantID create a service
//     principal credential, UseManagedIdentity forces a managed identity
//     credential, and the zero value falls back to DefaultAzureCredential,
//     which tries environment, workload identity and managed identity in order.
//
// Secrets are never logged or included in error messages.
type AzureAuthOptions struct {
	// ConnectionString enables SAS authentication. It is a secret and should
	// come from an environment variable or secret file, not a log line.
	ConnectionString string
	// Namespace is the fully qualified namespace, for example
	// myns.servicebus.windows.net, used for Entra ID authentication.
	Namespace string
	// Credential overrides automatic Entra ID credential construction.
	Credential azcore.TokenCredential
	// UseManagedIdentity forces a managed identity credential instead of the
	// default credential chain.
	UseManagedIdentity bool
	// ManagedIdentityClientID selects a user-assigned managed identity.
	ManagedIdentityClientID string
	// TenantID, ClientID and ClientSecret configure a service principal.
	TenantID     string
	ClientID     string
	ClientSecret string
}

func (a AzureAuthOptions) usesSAS() bool { return strings.TrimSpace(a.ConnectionString) != "" }

func (a AzureAuthOptions) validate(namespaceRequired bool) error {
	if a.usesSAS() || a.Credential != nil {
		return nil
	}
	if namespaceRequired && strings.TrimSpace(a.Namespace) == "" {
		return errors.New("azure: either a connection string or a fully qualified namespace is required")
	}
	spFields := 0
	for _, v := range []string{a.TenantID, a.ClientID, a.ClientSecret} {
		if strings.TrimSpace(v) != "" {
			spFields++
		}
	}
	if spFields != 0 && spFields != 3 {
		return errors.New("azure: tenant ID, client ID and client secret must be set together")
	}
	if a.ManagedIdentityClientID != "" && !a.UseManagedIdentity {
		return errors.New("azure: a managed identity client ID requires managed identity authentication")
	}
	return nil
}

// buildCredential constructs the Entra ID credential selected by the options.
// It performs no token request; the first send triggers authentication.
func (a AzureAuthOptions) buildCredential() (azcore.TokenCredential, error) {
	if a.Credential != nil {
		return a.Credential, nil
	}
	if strings.TrimSpace(a.TenantID) != "" && strings.TrimSpace(a.ClientID) != "" && strings.TrimSpace(a.ClientSecret) != "" {
		cred, err := azidentity.NewClientSecretCredential(a.TenantID, a.ClientID, a.ClientSecret, nil)
		if err != nil {
			return nil, fmt.Errorf("azure: creating service principal credential: %w", err)
		}
		return cred, nil
	}
	if a.UseManagedIdentity {
		var opts *azidentity.ManagedIdentityCredentialOptions
		if a.ManagedIdentityClientID != "" {
			opts = &azidentity.ManagedIdentityCredentialOptions{ID: azidentity.ClientID(a.ManagedIdentityClientID)}
		}
		cred, err := azidentity.NewManagedIdentityCredential(opts)
		if err != nil {
			return nil, fmt.Errorf("azure: creating managed identity credential: %w", err)
		}
		return cred, nil
	}
	opts := &azidentity.DefaultAzureCredentialOptions{TenantID: a.TenantID}
	cred, err := azidentity.NewDefaultAzureCredential(opts)
	if err != nil {
		return nil, fmt.Errorf("azure: creating default credential: %w", err)
	}
	return cred, nil
}

// azureRetrySettings is the shared retry policy for both Azure sinks.
type azureRetrySettings struct {
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         float64
	Sleep          func(time.Duration)
}

func (r *azureRetrySettings) withDefaults() error {
	if r.MaxRetries < 0 {
		return errors.New("azure: max retries must not be negative")
	}
	if r.MaxRetries == 0 {
		r.MaxRetries = DefaultAzureMaxRetries
	}
	if r.InitialBackoff <= 0 {
		r.InitialBackoff = DefaultAzureInitialBackoff
	}
	if r.MaxBackoff <= 0 {
		r.MaxBackoff = DefaultAzureMaxBackoff
	}
	if r.MaxBackoff < r.InitialBackoff {
		r.MaxBackoff = r.InitialBackoff
	}
	if r.Jitter < 0 || r.Jitter > 1 {
		return errors.New("azure: retry jitter must be between 0 and 1")
	}
	return nil
}

func (r *azureRetrySettings) sleep(ctx context.Context, d time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Sleep != nil {
		r.Sleep(d)
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// sendWithRetry runs op, retrying only errors that are likely to be transient.
// Context cancellation and permanent errors stop immediately.
func sendWithRetry(ctx context.Context, retry azureRetrySettings, op func(context.Context) error) error {
	var lastErr error
	for attempt := 0; attempt <= retry.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			if err := retry.sleep(ctx, backoffDelay(retry.InitialBackoff, retry.MaxBackoff, attempt, retry.Jitter)); err != nil {
				return err
			}
		}
		lastErr = op(ctx)
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isRetryableAzureError(lastErr) {
			break
		}
	}
	return lastErr
}

// isRetryableAzureError reports whether an Azure SDK or transport error is
// worth another attempt. 408, 425, 429 and 5xx responses are transient; 4xx
// authentication and authorisation errors are permanent.
func isRetryableAzureError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var respErr *azcore.ResponseError
	if errors.As(err, &respErr) {
		code := respErr.StatusCode
		return code == 408 || code == 425 || code == 429 || code >= 500
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return netErr.Timeout() || netErr.Temporary() //nolint:staticcheck // Temporary is how older transports report transient failures.
	}
	return false
}

// EventHubEvent is one record prepared for Event Hubs delivery.
type EventHubEvent struct {
	Body       []byte
	RecordID   string
	Kind       string
	Ledger     uint32
	ContractID string
	Time       time.Time
}

// EventHubSender is the delivery seam for Azure Event Hubs. Production code
// uses the SDK producer; tests substitute an in-memory sender.
type EventHubSender interface {
	SendEvents(ctx context.Context, events []EventHubEvent) error
	Close(ctx context.Context) error
}

// AzureEventHubsConfig configures the Event Hubs sink.
type AzureEventHubsConfig struct {
	Auth AzureAuthOptions
	// EventHubName is the Event Hub entity. It may be empty only when the
	// connection string carries EntityPath.
	EventHubName string
	// BatchSize is the maximum number of events sent per batch call.
	BatchSize int
	// Timeout bounds one send attempt.
	Timeout        time.Duration
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         float64
	// Decode controls whether XDR payloads are decoded, matching --json.
	Decode bool
	// Sender overrides the production SDK sender. Tests set it.
	Sender EventHubSender
	// Sleep overrides retry waiting. Tests set it.
	Sleep func(time.Duration)
}

// AzureEventHubsSink publishes records to Azure Event Hubs as JSON events.
//
// Delivery is at-least-once: a batch is retried on transient failures and an
// error is returned if it still fails, so the tailer does not advance the
// cursor past undelivered records. MessageID carries the record ID for Event
// Hubs duplicate detection when enabled on the hub.
type AzureEventHubsSink struct {
	sender EventHubSender
	owns   bool
	cfg    AzureEventHubsConfig
	retry  azureRetrySettings

	closeOnce sync.Once
	closeErr  error
	mu        sync.Mutex
	closed    bool
}

var (
	_ stream.Sink        = (*AzureEventHubsSink)(nil)
	_ stream.BatchSink   = (*AzureEventHubsSink)(nil)
	_ stream.ContextSink = (*AzureEventHubsSink)(nil)
)

// NewAzureEventHubsSink validates cfg and creates an Event Hubs sink. When
// cfg.Sender is nil it builds an Azure SDK producer with SAS or Entra ID
// authentication. No credential is logged or embedded in errors.
func NewAzureEventHubsSink(ctx context.Context, cfg AzureEventHubsConfig) (*AzureEventHubsSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := cfg.Auth.validate(true); err != nil && cfg.Sender == nil {
		return nil, err
	}
	if cfg.Sender == nil {
		if cfg.Auth.usesSAS() {
			if strings.TrimSpace(cfg.EventHubName) == "" && !strings.Contains(cfg.Auth.ConnectionString, "EntityPath=") {
				return nil, errors.New("azure event hubs: an Event Hub name is required")
			}
		} else if strings.TrimSpace(cfg.EventHubName) == "" {
			return nil, errors.New("azure event hubs: an Event Hub name is required")
		}
	}
	if cfg.BatchSize < 0 {
		return nil, fmt.Errorf("azure event hubs: batch size must not be negative, got %d", cfg.BatchSize)
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = DefaultAzureBatchSize
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("azure event hubs: timeout must not be negative, got %s", cfg.Timeout)
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultAzureTimeout
	}
	retry := azureRetrySettings{
		MaxRetries:     cfg.MaxRetries,
		InitialBackoff: cfg.InitialBackoff,
		MaxBackoff:     cfg.MaxBackoff,
		Jitter:         cfg.Jitter,
		Sleep:          cfg.Sleep,
	}
	if err := retry.withDefaults(); err != nil {
		return nil, err
	}

	sender := cfg.Sender
	owns := false
	if sender == nil {
		if cfg.Auth.usesSAS() {
			producer, err := azeventhubs.NewProducerClientFromConnectionString(cfg.Auth.ConnectionString, cfg.EventHubName, nil)
			if err != nil {
				return nil, fmt.Errorf("azure event hubs: creating SAS producer: %w", err)
			}
			sender = &sdkEventHubSender{client: producer}
			owns = true
		} else {
			cred, err := cfg.Auth.buildCredential()
			if err != nil {
				return nil, err
			}
			producer, err := azeventhubs.NewProducerClient(cfg.Auth.Namespace, cfg.EventHubName, cred, nil)
			if err != nil {
				return nil, fmt.Errorf("azure event hubs: creating Entra ID producer: %w", err)
			}
			sender = &sdkEventHubSender{client: producer}
			owns = true
		}
	}
	return &AzureEventHubsSink{sender: sender, owns: owns, cfg: cfg, retry: retry}, nil
}

// Emit implements stream.Sink.
func (s *AzureEventHubsSink) Emit(r stream.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
	defer cancel()
	return s.EmitContext(ctx, r)
}

// EmitContext implements stream.ContextSink.
func (s *AzureEventHubsSink) EmitContext(ctx context.Context, r stream.Record) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.emitChunks(ctx, []stream.Record{r})
}

// EmitBatch implements stream.BatchSink, splitting the batch at BatchSize.
func (s *AzureEventHubsSink) EmitBatch(records []stream.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
	defer cancel()
	return s.emitChunks(ctx, records)
}

func (s *AzureEventHubsSink) emitChunks(ctx context.Context, records []stream.Record) error {
	if len(records) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrAzureClosed
	}
	for start := 0; start < len(records); start += s.cfg.BatchSize {
		end := start + s.cfg.BatchSize
		if end > len(records) {
			end = len(records)
		}
		events := make([]EventHubEvent, 0, end-start)
		for _, r := range records[start:end] {
			body, err := MarshalRecord(r, s.cfg.Decode)
			if err != nil {
				return fmt.Errorf("azure event hubs: encoding record %s: %w", r.ID, err)
			}
			ev := EventHubEvent{
				Body:     body,
				RecordID: r.ID,
				Kind:     string(r.Kind),
				Ledger:   r.Sequence,
				Time:     r.Time,
			}
			if id := recordContractID(r); id != "" {
				ev.ContractID = id
			}
			events = append(events, ev)
		}
		err := sendWithRetry(ctx, s.retry, func(attemptCtx context.Context) error {
			return s.sender.SendEvents(attemptCtx, events)
		})
		if err != nil {
			return fmt.Errorf("azure event hubs: sending %d event(s): %w", len(events), err)
		}
	}
	return nil
}

// Flush implements stream.Sink. Sends are synchronous, so there is nothing
// buffered to flush.
func (*AzureEventHubsSink) Flush() error { return nil }

// Close closes the SDK producer if this sink created it. It is idempotent.
func (s *AzureEventHubsSink) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		if s.owns {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s.closeErr = s.sender.Close(ctx)
		}
	})
	return s.closeErr
}

// sdkEventHubSender adapts azeventhubs.ProducerClient to EventHubSender.
type sdkEventHubSender struct {
	client *azeventhubs.ProducerClient
}

func (s *sdkEventHubSender) SendEvents(ctx context.Context, events []EventHubEvent) error {
	batch, err := s.client.NewEventDataBatch(ctx, nil)
	if err != nil {
		return err
	}
	for _, ev := range events {
		id := ev.RecordID
		hubEvent := &azeventhubs.EventData{
			Body:      ev.Body,
			MessageID: &id,
			Properties: map[string]any{
				"prism-record-id": ev.RecordID,
				"prism-kind":      ev.Kind,
				"prism-ledger":    ev.Ledger,
				"prism-schema":    RecordSchemaVersion,
			},
		}
		if ev.ContractID != "" {
			hubEvent.Properties["prism-contract-id"] = ev.ContractID
		}
		if !ev.Time.IsZero() {
			hubEvent.Properties["prism-time"] = ev.Time.UTC().Format(time.RFC3339Nano)
		}
		if err := batch.AddEventData(hubEvent, nil); err != nil {
			return err
		}
	}
	return s.client.SendEventDataBatch(ctx, batch, nil)
}

func (s *sdkEventHubSender) Close(ctx context.Context) error {
	return s.client.Close(ctx)
}

// ServiceBusMessage is one record prepared for Service Bus delivery.
type ServiceBusMessage struct {
	Body       []byte
	MessageID  string
	Kind       string
	Ledger     uint32
	ContractID string
	Time       time.Time
}

// ServiceBusSender is the delivery seam for Azure Service Bus. Production
// code uses the SDK sender; tests substitute an in-memory sender.
type ServiceBusSender interface {
	SendMessages(ctx context.Context, messages []ServiceBusMessage) error
	Close(ctx context.Context) error
}

// AzureServiceBusConfig configures the Service Bus sink.
type AzureServiceBusConfig struct {
	Auth AzureAuthOptions
	// Queue is the destination queue. Set Queue or Topic, not both.
	Queue string
	// Topic is the destination topic. Set Queue or Topic, not both.
	Topic string
	// BatchSize is the maximum number of messages sent per batch call.
	BatchSize      int
	Timeout        time.Duration
	MaxRetries     int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Jitter         float64
	Decode         bool
	// Sender overrides the production SDK sender. Tests set it.
	Sender ServiceBusSender
	// Sleep overrides retry waiting. Tests set it.
	Sleep func(time.Duration)
}

// AzureServiceBusSink publishes records to an Azure Service Bus queue or topic.
//
// Delivery is at-least-once: transient failures are retried, permanent errors
// and exhausted retries are returned so the cursor does not advance past
// undelivered records. MessageID carries the record ID, and prism metadata is
// attached as application properties.
type AzureServiceBusSink struct {
	sender ServiceBusSender
	client *azservicebus.Client
	owns   bool
	entity string
	cfg    AzureServiceBusConfig
	retry  azureRetrySettings

	closeOnce sync.Once
	closeErr  error
	mu        sync.Mutex
	closed    bool
}

var (
	_ stream.Sink        = (*AzureServiceBusSink)(nil)
	_ stream.BatchSink   = (*AzureServiceBusSink)(nil)
	_ stream.ContextSink = (*AzureServiceBusSink)(nil)
)

// NewAzureServiceBusSink validates cfg and creates a Service Bus sink.
func NewAzureServiceBusSink(ctx context.Context, cfg AzureServiceBusConfig) (*AzureServiceBusSink, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	queue := strings.TrimSpace(cfg.Queue)
	topic := strings.TrimSpace(cfg.Topic)
	if queue != "" && topic != "" {
		return nil, errors.New("azure service bus: set either a queue or a topic, not both")
	}
	if queue == "" && topic == "" {
		return nil, errors.New("azure service bus: a queue or topic is required")
	}
	entity := queue
	if entity == "" {
		entity = topic
	}
	if cfg.Sender == nil {
		if err := cfg.Auth.validate(true); err != nil {
			return nil, err
		}
	}
	if cfg.BatchSize < 0 {
		return nil, fmt.Errorf("azure service bus: batch size must not be negative, got %d", cfg.BatchSize)
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = DefaultAzureBatchSize
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("azure service bus: timeout must not be negative, got %s", cfg.Timeout)
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = DefaultAzureTimeout
	}
	retry := azureRetrySettings{
		MaxRetries:     cfg.MaxRetries,
		InitialBackoff: cfg.InitialBackoff,
		MaxBackoff:     cfg.MaxBackoff,
		Jitter:         cfg.Jitter,
		Sleep:          cfg.Sleep,
	}
	if err := retry.withDefaults(); err != nil {
		return nil, err
	}

	sender := cfg.Sender
	owns := false
	var client *azservicebus.Client
	if sender == nil {
		var err error
		if cfg.Auth.usesSAS() {
			client, err = azservicebus.NewClientFromConnectionString(cfg.Auth.ConnectionString, nil)
			if err != nil {
				return nil, fmt.Errorf("azure service bus: creating SAS client: %w", err)
			}
		} else {
			cred, credErr := cfg.Auth.buildCredential()
			if credErr != nil {
				return nil, credErr
			}
			client, err = azservicebus.NewClient(cfg.Auth.Namespace, cred, nil)
			if err != nil {
				return nil, fmt.Errorf("azure service bus: creating Entra ID client: %w", err)
			}
		}
		sdkSender, err := client.NewSender(entity, nil)
		if err != nil {
			_ = client.Close(ctx)
			return nil, fmt.Errorf("azure service bus: creating sender for %q: %w", entity, err)
		}
		sender = &sdkServiceBusSender{sender: sdkSender}
		owns = true
	}
	return &AzureServiceBusSink{sender: sender, client: client, owns: owns, entity: entity, cfg: cfg, retry: retry}, nil
}

// Entity returns the queue or topic this sink publishes to.
func (s *AzureServiceBusSink) Entity() string { return s.entity }

// Emit implements stream.Sink.
func (s *AzureServiceBusSink) Emit(r stream.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
	defer cancel()
	return s.EmitContext(ctx, r)
}

// EmitContext implements stream.ContextSink.
func (s *AzureServiceBusSink) EmitContext(ctx context.Context, r stream.Record) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.emitChunks(ctx, []stream.Record{r})
}

// EmitBatch implements stream.BatchSink, splitting the batch at BatchSize.
func (s *AzureServiceBusSink) EmitBatch(records []stream.Record) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.Timeout)
	defer cancel()
	return s.emitChunks(ctx, records)
}

func (s *AzureServiceBusSink) emitChunks(ctx context.Context, records []stream.Record) error {
	if len(records) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrAzureClosed
	}
	for start := 0; start < len(records); start += s.cfg.BatchSize {
		end := start + s.cfg.BatchSize
		if end > len(records) {
			end = len(records)
		}
		msgs := make([]ServiceBusMessage, 0, end-start)
		for _, r := range records[start:end] {
			body, err := MarshalRecord(r, s.cfg.Decode)
			if err != nil {
				return fmt.Errorf("azure service bus: encoding record %s: %w", r.ID, err)
			}
			msg := ServiceBusMessage{
				Body:      body,
				MessageID: r.ID,
				Kind:      string(r.Kind),
				Ledger:    r.Sequence,
				Time:      r.Time,
			}
			if id := recordContractID(r); id != "" {
				msg.ContractID = id
			}
			msgs = append(msgs, msg)
		}
		err := sendWithRetry(ctx, s.retry, func(attemptCtx context.Context) error {
			return s.sender.SendMessages(attemptCtx, msgs)
		})
		if err != nil {
			return fmt.Errorf("azure service bus: sending %d message(s) to %q: %w", len(msgs), s.entity, err)
		}
	}
	return nil
}

// Flush implements stream.Sink. Sends are synchronous, so there is nothing
// buffered to flush.
func (*AzureServiceBusSink) Flush() error { return nil }

// Close closes the SDK sender and client if this sink created them. It is
// idempotent.
func (s *AzureServiceBusSink) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		if s.owns {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s.closeErr = s.sender.Close(ctx)
			if s.client != nil {
				s.closeErr = errors.Join(s.closeErr, s.client.Close(ctx))
			}
		}
	})
	return s.closeErr
}

// sdkServiceBusSender adapts azservicebus.Sender to ServiceBusSender.
type sdkServiceBusSender struct {
	sender *azservicebus.Sender
}

func (s *sdkServiceBusSender) SendMessages(ctx context.Context, messages []ServiceBusMessage) error {
	batch, err := s.sender.NewMessageBatch(ctx, nil)
	if err != nil {
		return err
	}
	for _, m := range messages {
		id := m.MessageID
		contentType := "application/json"
		appProps := map[string]any{
			"prism-record-id": m.MessageID,
			"prism-kind":      m.Kind,
			"prism-ledger":    m.Ledger,
			"prism-schema":    RecordSchemaVersion,
		}
		if m.ContractID != "" {
			appProps["prism-contract-id"] = m.ContractID
		}
		if !m.Time.IsZero() {
			appProps["prism-time"] = m.Time.UTC().Format(time.RFC3339Nano)
		}
		msg := &azservicebus.Message{
			Body:                  m.Body,
			MessageID:             &id,
			ContentType:           &contentType,
			ApplicationProperties: appProps,
		}
		if err := batch.AddMessage(msg, nil); err != nil {
			return err
		}
	}
	return s.sender.SendMessageBatch(ctx, batch, nil)
}

func (s *sdkServiceBusSender) Close(ctx context.Context) error {
	return s.sender.Close(ctx)
}
