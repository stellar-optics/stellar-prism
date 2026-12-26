// Package awssig provides a single AWS Signature Version 4 request signer and
// shared AWS credential/config loading for prism's AWS integrations.
package awssig

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

const defaultRegion = "us-east-1"

// ConfigOptions configures AWS credential and region resolution.
//
// When Credentials is nil and both AccessKey and SecretKey are empty,
// LoadCredentials falls back to the AWS SDK default credential chain
// (environment variables, shared config/credentials, SSO, WebIdentity/IRSA,
// ECS container credentials, and EC2 IMDS) with automatic credential refresh.
type ConfigOptions struct {
	Region       string
	AccessKey    string
	SecretKey    string
	SessionToken string
	Credentials  aws.CredentialsProvider
}

// LoadCredentials resolves an aws.CredentialsProvider and effective region.
func LoadCredentials(ctx context.Context, opts ConfigOptions) (aws.CredentialsProvider, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	hasAccess := strings.TrimSpace(opts.AccessKey) != ""
	hasSecret := strings.TrimSpace(opts.SecretKey) != ""
	if hasAccess != hasSecret {
		return nil, "", errors.New("aws: both AccessKey and SecretKey must be set when using static credentials")
	}

	region := strings.TrimSpace(opts.Region)

	if opts.Credentials != nil {
		if region == "" {
			region = defaultRegion
		}
		return opts.Credentials, region, nil
	}

	if hasAccess && hasSecret {
		if region == "" {
			region = defaultRegion
		}
		provider := aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			opts.AccessKey,
			opts.SecretKey,
			opts.SessionToken,
		))
		return provider, region, nil
	}

	var loadOpts []func(*config.LoadOptions) error
	if region != "" {
		loadOpts = append(loadOpts, config.WithRegion(region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, "", fmt.Errorf("aws config: %w", err)
	}
	if region == "" {
		region = strings.TrimSpace(cfg.Region)
	}
	if region == "" {
		region = defaultRegion
	}
	return cfg.Credentials, region, nil
}

// SigningInput is everything SigV4 needs to sign one HTTP request.
type SigningInput struct {
	Method         string
	CanonicalURI   string
	CanonicalQuery string
	// Headers are lowercase header names, including host. Authorization mutates
	// this map to add x-amz-content-sha256, x-amz-date, and (when
	// Credentials.SessionToken is non-empty) x-amz-security-token.
	Headers     map[string]string
	Payload     []byte
	Credentials aws.Credentials
	Region      string
	Service     string
	Now         time.Time
}

// Authorization computes the AWS4-HMAC-SHA256 Authorization header value for in
// and populates the derived x-amz-* headers on in.Headers.
func Authorization(in SigningInput) string {
	const algorithm = "AWS4-HMAC-SHA256"

	now := in.Now.UTC()
	amzDate := now.Format("20060102T150405Z")
	date := now.Format("20060102")
	payloadHash := SHA256Hex(in.Payload)

	in.Headers["x-amz-content-sha256"] = payloadHash
	in.Headers["x-amz-date"] = amzDate
	if in.Credentials.SessionToken != "" {
		if _, exists := in.Headers["x-amz-security-token"]; !exists {
			in.Headers["x-amz-security-token"] = in.Credentials.SessionToken
		}
	}

	names := make([]string, 0, len(in.Headers))
	for name := range in.Headers {
		names = append(names, strings.ToLower(name))
	}
	sort.Strings(names)

	headerLines := make([]string, 0, len(names))
	for _, name := range names {
		headerLines = append(headerLines, name+":"+strings.TrimSpace(in.Headers[name]))
	}
	signedHeaders := strings.Join(names, ";")

	// CanonicalHeaders itself ends with a newline and the format adds another
	// before SignedHeaders, which is why there is a blank line between them.
	canonicalRequest := in.Method + "\n" +
		in.CanonicalURI + "\n" +
		in.CanonicalQuery + "\n" +
		strings.Join(headerLines, "\n") + "\n\n" +
		signedHeaders + "\n" +
		payloadHash

	scope := date + "/" + in.Region + "/" + in.Service + "/aws4_request"
	stringToSign := algorithm + "\n" + amzDate + "\n" + scope + "\n" + SHA256Hex([]byte(canonicalRequest))

	signingKey := hmacSHA256([]byte("AWS4"+in.Credentials.SecretAccessKey), date)
	signingKey = hmacSHA256(signingKey, in.Region)
	signingKey = hmacSHA256(signingKey, in.Service)
	signingKey = hmacSHA256(signingKey, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	return algorithm + " Credential=" + in.Credentials.AccessKeyID + "/" + scope +
		",SignedHeaders=" + signedHeaders +
		",Signature=" + signature
}

// SHA256Hex returns the lowercase hex-encoded SHA-256 digest of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// URIEncode implements the strict encoding SigV4 canonicalisation requires:
// only unreserved characters survive, every other byte becomes %XX with
// uppercase hex, and a slash survives only when encodeSlash is false.
//
// net/url.PathEscape is deliberately not used: it leaves characters such as
// '$' alone, which changes the canonical request and breaks the signature.
func URIEncode(s string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"

	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '_', c == '.', c == '~':
			b.WriteByte(c)
		case c == '/' && !encodeSlash:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}
