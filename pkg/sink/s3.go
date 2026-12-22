package sink

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/stellar-optics/stellar-prism/internal/awssig"
)

const defaultUploadTimeout = 30 * time.Second

// S3Options configures an S3Store. See
// docs/sinks/parquet_and_cloud_storage.md for CLI flags, credentials, and
// object key layout.
type S3Options struct {
	// Endpoint is the service URL, for example
	// https://s3.us-east-1.amazonaws.com or a MinIO gateway.
	Endpoint string
	// Bucket is the destination bucket. Required.
	Bucket string
	// Region is the signing region. Zero uses the AWS SDK resolved region or us-east-1.
	Region string
	// AccessKey and SecretKey are optional static credentials. When both are
	// empty and Credentials is nil, NewS3Store uses the AWS SDK default
	// credential chain (environment, shared config, IRSA, IMDS, SSO).
	AccessKey string
	SecretKey string
	// SessionToken is set for temporary static credentials. It is signed as
	// x-amz-security-token.
	SessionToken string
	// Credentials overrides the AWS credential provider when set.
	Credentials aws.CredentialsProvider
	// Client performs the upload. Nil builds one with Timeout.
	Client *http.Client
	// Timeout bounds a single request when Client is nil. Zero uses 30s.
	Timeout time.Duration
	// Now is the signing clock. Tests set it; nil means time.Now.
	Now func() time.Time
	// MaxResponseBytes bounds the error body kept in a returned error. Zero
	// uses 4KiB.
	MaxResponseBytes int64
	// VirtualHosted addresses the bucket as <bucket>.<endpoint> instead of
	// putting it in the path. Some gateways only support path style, which is
	// the default.
	VirtualHosted bool
}

// S3Store uploads objects to an S3-compatible bucket with a SigV4-signed PUT.
//
// It deliberately uses the HTTP API rather than the S3 SDK client: the sink only
// ever writes immutable objects, and it shares the internal SigV4 signer and
// AWS SDK default credential chain with KMS.
type S3Store struct {
	endpoint *url.URL
	opts     S3Options
	creds    aws.CredentialsProvider
	region   string
	client   *http.Client
	now      func() time.Time
}

// NewS3Store validates opts and builds the store.
func NewS3Store(opts S3Options) (*S3Store, error) {
	endpoint := strings.TrimSpace(opts.Endpoint)
	if endpoint == "" {
		return nil, fmt.Errorf("s3: Endpoint is required")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("s3: invalid endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("s3: endpoint %q must use http or https", opts.Endpoint)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("s3: endpoint %q has no host", opts.Endpoint)
	}
	if strings.TrimSpace(opts.Bucket) == "" {
		return nil, fmt.Errorf("s3: Bucket is required")
	}

	creds, region, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
		Region:       opts.Region,
		AccessKey:    opts.AccessKey,
		SecretKey:    opts.SecretKey,
		SessionToken: opts.SessionToken,
		Credentials:  opts.Credentials,
	})
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}
	opts.Region = region

	if opts.Timeout <= 0 {
		opts.Timeout = defaultUploadTimeout
	}
	if opts.MaxResponseBytes <= 0 {
		opts.MaxResponseBytes = defaultWebhookResponseBytes
	}

	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: opts.Timeout}
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	return &S3Store{
		endpoint: parsed,
		opts:     opts,
		creds:    creds,
		region:   region,
		client:   client,
		now:      now,
	}, nil
}

// PutObject implements ObjectStore.
func (s *S3Store) PutObject(ctx context.Context, key string, body []byte, contentType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	key = strings.TrimLeft(key, "/")
	if key == "" {
		return fmt.Errorf("s3: object key is required")
	}

	creds, err := s.creds.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("s3: retrieving AWS credentials: %w", err)
	}

	host := s.endpoint.Host
	basePath := strings.TrimRight(s.endpoint.EscapedPath(), "/")
	var canonicalURI string
	if s.opts.VirtualHosted {
		host = s.opts.Bucket + "." + s.endpoint.Host
		canonicalURI = basePath + "/" + awssig.URIEncode(key, false)
	} else {
		canonicalURI = basePath + "/" + awssig.URIEncode(s.opts.Bucket, true) + "/" + awssig.URIEncode(key, false)
	}

	headers := map[string]string{
		"host":         host,
		"content-type": contentType,
	}

	authorization := awssig.Authorization(awssig.SigningInput{
		Method:       http.MethodPut,
		CanonicalURI: canonicalURI,
		Headers:      headers,
		Payload:      body,
		Credentials:  creds,
		Region:       s.region,
		Service:      "s3",
		Now:          s.now(),
	})

	rawURL := s.endpoint.Scheme + "://" + host + canonicalURI
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, rawURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("s3: building request for %s: %w", key, err)
	}
	for name, value := range headers {
		if name == "host" {
			continue
		}
		req.Header.Set(name, value)
	}
	req.Header.Set("Authorization", authorization)

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("s3: uploading %s: %w", key, err)
	}
	defer func() { _ = resp.Body.Close() }()

	responseBody, readErr := io.ReadAll(io.LimitReader(resp.Body, s.opts.MaxResponseBytes))
	if readErr != nil {
		return fmt.Errorf("s3: reading response for %s: %w", key, readErr)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("s3: uploading %s: server responded %s: %s",
		key, http.StatusText(resp.StatusCode), strings.TrimSpace(string(responseBody)))
}
