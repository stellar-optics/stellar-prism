package awssig_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/stellar-optics/stellar-prism/internal/awssig"
)

func TestAuthorizationMatchesAWSExample(t *testing.T) {
	t.Parallel()

	got := awssig.Authorization(awssig.SigningInput{
		Method:       "PUT",
		CanonicalURI: "/test%24file.text",
		Headers: map[string]string{
			"date":                 "Fri, 24 May 2013 00:00:00 GMT",
			"host":                 "examplebucket.s3.amazonaws.com",
			"x-amz-storage-class":  "REDUCED_REDUNDANCY",
			"x-amz-content-sha256": "ignored-and-recomputed",
		},
		Payload: []byte("Welcome to Amazon S3."),
		Credentials: aws.Credentials{
			AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
			SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		},
		Region:  "us-east-1",
		Service: "s3",
		Now:     time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC),
	})

	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request," +
		"SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class," +
		"Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
	if got != want {
		t.Errorf("authorization mismatch\n got: %s\nwant: %s", got, want)
	}
}

func TestAuthorizationIncludesSessionToken(t *testing.T) {
	t.Parallel()

	headers := map[string]string{"host": "kms.us-east-1.amazonaws.com"}
	got := awssig.Authorization(awssig.SigningInput{
		Method:       "POST",
		CanonicalURI: "/",
		Headers:      headers,
		Payload:      []byte("{}"),
		Credentials: aws.Credentials{
			AccessKeyID:     "ASIAEXAMPLE",
			SecretAccessKey: "secret",
			SessionToken:    "session-token-123",
		},
		Region:  "us-east-1",
		Service: "kms",
		Now:     time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	})

	if headers["x-amz-security-token"] != "session-token-123" {
		t.Errorf("x-amz-security-token = %q, want session-token-123", headers["x-amz-security-token"])
	}
	if !strings.Contains(got, "x-amz-security-token") {
		t.Errorf("Authorization = %q, want x-amz-security-token in SignedHeaders", got)
	}
}

func TestURIEncodeSlashOption(t *testing.T) {
	t.Parallel()

	if got := awssig.URIEncode("a b/c$d~", false); got != "a%20b/c%24d~" {
		t.Errorf("URIEncode() = %q", got)
	}
	if got := awssig.URIEncode("a/b", true); got != "a%2Fb" {
		t.Errorf("URIEncode(encodeSlash) = %q", got)
	}
}

func TestLoadCredentials(t *testing.T) {
	t.Run("rejects partial static credentials", func(t *testing.T) {
		if _, _, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
			AccessKey: "only-access",
		}); err == nil {
			t.Fatal("expected error when SecretKey is missing")
		}
		if _, _, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
			SecretKey: "only-secret",
		}); err == nil {
			t.Fatal("expected error when AccessKey is missing")
		}
	})

	t.Run("static credentials", func(t *testing.T) {
		provider, region, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
			AccessKey:    "AKIA123",
			SecretKey:    "secret123",
			SessionToken: "tok123",
		})
		if err != nil {
			t.Fatalf("LoadCredentials() error = %v", err)
		}
		if region != "us-east-1" {
			t.Errorf("region = %q, want us-east-1", region)
		}
		creds, err := provider.Retrieve(context.Background())
		if err != nil {
			t.Fatalf("Retrieve() error = %v", err)
		}
		if creds.AccessKeyID != "AKIA123" || creds.SecretAccessKey != "secret123" || creds.SessionToken != "tok123" {
			t.Errorf("unexpected credentials: %+v", creds)
		}
	})

	t.Run("custom credentials provider", func(t *testing.T) {
		custom := credentials.NewStaticCredentialsProvider("CUSTOM", "SECRET", "")
		provider, region, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{
			Region:      "eu-west-1",
			Credentials: custom,
		})
		if err != nil {
			t.Fatalf("LoadCredentials() error = %v", err)
		}
		if region != "eu-west-1" {
			t.Errorf("region = %q, want eu-west-1", region)
		}
		creds, err := provider.Retrieve(context.Background())
		if err != nil {
			t.Fatalf("Retrieve() error = %v", err)
		}
		if creds.AccessKeyID != "CUSTOM" {
			t.Errorf("AccessKeyID = %q, want CUSTOM", creds.AccessKeyID)
		}
	})

	t.Run("default chain picks up env vars", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "ENVKEY")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "ENVSECRET")
		t.Setenv("AWS_REGION", "ap-southeast-1")

		provider, region, err := awssig.LoadCredentials(context.Background(), awssig.ConfigOptions{})
		if err != nil {
			t.Fatalf("LoadCredentials() error = %v", err)
		}
		if region != "ap-southeast-1" {
			t.Errorf("region = %q, want ap-southeast-1", region)
		}
		creds, err := provider.Retrieve(context.Background())
		if err != nil {
			t.Fatalf("Retrieve() error = %v", err)
		}
		if creds.AccessKeyID != "ENVKEY" || creds.SecretAccessKey != "ENVSECRET" {
			t.Errorf("unexpected credentials: %+v", creds)
		}
	})
}
