package sink

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/stellar-optics/stellar-prism/internal/awssig"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

const (
	// KinesisBatchLimit is the maximum number of records per PutRecords API call.
	KinesisBatchLimit = 500
	// KinesisMaxBatchBytes is the 5 MiB PutRecords request payload limit.
	KinesisMaxBatchBytes = 5 << 20
	// KinesisMaxPartitionKeyLen is the maximum UTF-8 byte length of a Kinesis partition key.
	KinesisMaxPartitionKeyLen = 256

	defaultKinesisTimeout    = 30 * time.Second
	defaultKinesisMaxRetries = 3
	defaultKinesisBaseDelay  = 100 * time.Millisecond
	defaultKinesisMaxDelay   = 2 * time.Second
)

// KinesisOptions configures a KinesisSink.
type KinesisOptions struct {
	// Stream is the Kinesis Data Stream name or ARN. Required.
	Stream string
	// Region is the AWS signing region. Empty uses the AWS SDK resolved region or us-east-1.
	Region string
	// Endpoint overrides the Kinesis service URL (e.g. for LocalStack or tests).
	Endpoint string
	// AccessKey, SecretKey, and SessionToken are optional static credentials.
	// When both AccessKey and SecretKey are empty and Credentials is nil, the
	// AWS SDK default credential chain is used.
	AccessKey    string
	SecretKey    string
	SessionToken string
	// Credentials overrides the AWS credential provider when set.
	Credentials aws.CredentialsProvider
	// PartitionBy selects the record field used as the Kinesis PartitionKey.
	// Empty defaults to PartitionContract.
	PartitionBy KafkaPartition
	// Decode enables lens decoding of XDR payloads.
	Decode bool
	// MaxRetries bounds partial-failure retries per PutRecords call. Zero uses
	// defaultKinesisMaxRetries (3); negative disables retries.
	MaxRetries int
	// RetryBaseDelay and RetryMaxDelay bound exponential backoff on partial failures.
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
	// Client performs HTTP requests. Nil builds one with Timeout.
	Client *http.Client
	// Timeout bounds a single HTTP request. Zero uses 30s.
	Timeout time.Duration
	// Now is the signing clock. Nil means time.Now.
	Now func() time.Time
}

// KinesisSink publishes stream records to Amazon Kinesis Data Streams using
// SigV4-signed PutRecords calls with batching and per-record retry handling.
type KinesisSink struct {
	stream      string
	isARN       bool
	endpoint    *url.URL
	region      string
	creds       aws.CredentialsProvider
	partitionBy KafkaPartition
	decode      bool
	maxRetries  int
	baseDelay   time.Duration
	maxDelay    time.Duration
	client      *http.Client
	now         func() time.Time
}

var (
	_ stream.Sink      = (*KinesisSink)(nil)
	_ stream.BatchSink = (*KinesisSink)(nil)
)

// NewKinesisSink validates opts and constructs a KinesisSink.
func NewKinesisSink(opts KinesisOptions) (*KinesisSink, error) {
	streamName := strings.TrimSpace(opts.Stream)
	if streamName == "" {
		return nil, fmt.Errorf("kinesis: Stream is required")
	}

	partitionBy, err := ParseKafkaPartition(string(opts.PartitionBy))
	if err != nil {
		return nil, fmt.Errorf("kinesis: %w", err)
	}

	creds, region, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
		Region:       opts.Region,
		AccessKey:    opts.AccessKey,
		SecretKey:    opts.SecretKey,
		SessionToken: opts.SessionToken,
		Credentials:  opts.Credentials,
	})
	if err != nil {
		return nil, fmt.Errorf("kinesis: %w", err)
	}

	rawEndpoint := strings.TrimSpace(opts.Endpoint)
	if rawEndpoint == "" {
		rawEndpoint = fmt.Sprintf("https://kinesis.%s.amazonaws.com", region)
	}
	parsed, err := url.Parse(rawEndpoint)
	if err != nil {
		return nil, fmt.Errorf("kinesis: invalid endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("kinesis: endpoint %q must use http or https", rawEndpoint)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("kinesis: endpoint %q has no host", rawEndpoint)
	}

	maxRetries := opts.MaxRetries
	if maxRetries == 0 {
		maxRetries = defaultKinesisMaxRetries
	} else if maxRetries < 0 {
		maxRetries = 0
	}

	baseDelay := opts.RetryBaseDelay
	if baseDelay <= 0 {
		baseDelay = defaultKinesisBaseDelay
	}
	maxDelay := opts.RetryMaxDelay
	if maxDelay <= 0 {
		maxDelay = defaultKinesisMaxDelay
	}

	client := opts.Client
	if client == nil {
		timeout := opts.Timeout
		if timeout <= 0 {
			timeout = defaultKinesisTimeout
		}
		client = &http.Client{Timeout: timeout}
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	return &KinesisSink{
		stream:      streamName,
		isARN:       strings.HasPrefix(streamName, "arn:"),
		endpoint:    parsed,
		region:      region,
		creds:       creds,
		partitionBy: partitionBy,
		decode:      opts.Decode,
		maxRetries:  maxRetries,
		baseDelay:   baseDelay,
		maxDelay:    maxDelay,
		client:      client,
		now:         now,
	}, nil
}

type kinesisPutRecordEntry struct {
	Data         string `json:"Data"`
	PartitionKey string `json:"PartitionKey"`
	rawBytes     int
}

type kinesisPutRecordsRequest struct {
	StreamName string                  `json:"StreamName,omitempty"`
	StreamARN  string                  `json:"StreamARN,omitempty"`
	Records    []kinesisPutRecordEntry `json:"Records"`
}

type kinesisPutRecordsResponse struct {
	FailedRecordCount int `json:"FailedRecordCount"`
	Records           []struct {
		SequenceNumber string `json:"SequenceNumber"`
		ShardId        string `json:"ShardId"`
		ErrorCode      string `json:"ErrorCode"`
		ErrorMessage   string `json:"ErrorMessage"`
	} `json:"Records"`
}

// Emit implements stream.Sink by sending one record.
func (s *KinesisSink) Emit(r stream.Record) error {
	return s.EmitBatch([]stream.Record{r})
}

// EmitBatch implements stream.BatchSink, splitting records into PutRecords
// batches bounded by KinesisBatchLimit (500) and KinesisMaxBatchBytes (5 MiB),
// and retrying per-record partial failures with exponential backoff.
func (s *KinesisSink) EmitBatch(records []stream.Record) error {
	if len(records) == 0 {
		return nil
	}

	entries := make([]kinesisPutRecordEntry, 0, len(records))
	for _, r := range records {
		body, err := EncodeRecord(r, s.decode)
		if err != nil {
			return fmt.Errorf("kinesis: encoding record %s: %w", r.ID, err)
		}
		pk := kinesisPartitionKey(r, s.partitionBy)
		entries = append(entries, kinesisPutRecordEntry{
			Data:         base64.StdEncoding.EncodeToString(body),
			PartitionKey: pk,
			rawBytes:     len(body) + len(pk),
		})
	}

	for len(entries) > 0 {
		count := 0
		batchBytes := 0
		for count < len(entries) && count < KinesisBatchLimit {
			nextBytes := entries[count].rawBytes
			if count > 0 && batchBytes+nextBytes > KinesisMaxBatchBytes {
				break
			}
			batchBytes += nextBytes
			count++
		}
		if err := s.sendWithRetry(context.Background(), entries[:count]); err != nil {
			return err
		}
		entries = entries[count:]
	}
	return nil
}

// Flush implements stream.Sink.
func (*KinesisSink) Flush() error { return nil }

// Close implements io.Closer.
func (*KinesisSink) Close() error { return nil }

func (s *KinesisSink) sendWithRetry(ctx context.Context, entries []kinesisPutRecordEntry) error {
	pending := entries
	for attempt := 0; ; attempt++ {
		resp, err := s.putRecords(ctx, pending)
		if err != nil {
			return err
		}
		if resp.FailedRecordCount == 0 {
			return nil
		}

		var failed []kinesisPutRecordEntry
		var firstCode, firstMsg string
		nonRetryable := false
		for i, res := range resp.Records {
			if res.ErrorCode == "" {
				continue
			}
			if firstCode == "" {
				firstCode = res.ErrorCode
				firstMsg = res.ErrorMessage
			}
			if res.ErrorCode == "ValidationException" {
				nonRetryable = true
			}
			if i < len(pending) {
				failed = append(failed, pending[i])
			}
		}

		if len(failed) == 0 {
			return fmt.Errorf("kinesis: PutRecords reported %d failed records without error details", resp.FailedRecordCount)
		}
		if nonRetryable || attempt >= s.maxRetries {
			return fmt.Errorf("kinesis: %d record(s) failed (%s: %s)", len(failed), firstCode, firstMsg)
		}

		delay := backoffDelay(s.baseDelay, s.maxDelay, attempt+1, 0.2)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("kinesis: retry cancelled: %w", ctx.Err())
		case <-timer.C:
		}
		pending = failed
	}
}

func (s *KinesisSink) putRecords(ctx context.Context, entries []kinesisPutRecordEntry) (*kinesisPutRecordsResponse, error) {
	reqBody := kinesisPutRecordsRequest{Records: entries}
	if s.isARN {
		reqBody.StreamARN = s.stream
	} else {
		reqBody.StreamName = s.stream
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("kinesis: marshaling PutRecords: %w", err)
	}

	creds, err := s.creds.Retrieve(ctx)
	if err != nil {
		return nil, fmt.Errorf("kinesis: retrieving AWS credentials: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.endpoint.String(), bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("kinesis: building request: %w", err)
	}
	canonicalURI := s.endpoint.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	headers := map[string]string{
		"host":         host,
		"content-type": "application/x-amz-json-1.1",
		"x-amz-target": "Kinesis_20131202.PutRecords",
	}
	authorization := awssig.Authorization(awssig.SigningInput{
		Method:       http.MethodPost,
		CanonicalURI: canonicalURI,
		Headers:      headers,
		Payload:      payload,
		Credentials:  creds,
		Region:       s.region,
		Service:      "kinesis",
		Now:          s.now(),
	})

	for name, value := range headers {
		if name == "host" {
			continue
		}
		req.Header.Set(name, value)
	}
	req.Header.Set("Authorization", authorization)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kinesis: PutRecords: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, defaultWebhookResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("kinesis: reading PutRecords response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kinesis: PutRecords responded %s: %s",
			http.StatusText(resp.StatusCode), strings.TrimSpace(string(body)))
	}

	var out kinesisPutRecordsResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("kinesis: decoding PutRecords response: %w", err)
	}
	return &out, nil
}

func kinesisPartitionKey(r stream.Record, by KafkaPartition) string {
	pk := string(kafkaKey(r, by))
	if len(pk) > KinesisMaxPartitionKeyLen {
		return pk[:KinesisMaxPartitionKeyLen]
	}
	return pk
}
