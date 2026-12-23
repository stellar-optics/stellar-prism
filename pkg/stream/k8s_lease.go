package stream

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	defaultK8sTokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	defaultK8sCAFile        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	defaultK8sNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	defaultK8sLeaseName     = "prism-leader"
	k8sMicroTimeFormat      = "2006-01-02T15:04:05.000000Z"
)

// K8sLeaseConfig configures a Kubernetes coordination.k8s.io/v1 Lease backend.
//
// When running inside a pod, all connection settings default to the in-cluster
// service account environment (KUBERNETES_SERVICE_HOST, KUBERNETES_SERVICE_PORT,
// and /var/run/secrets/kubernetes.io/serviceaccount/*).
type K8sLeaseConfig struct {
	// Name is the Kubernetes Lease object name. Defaults to "prism-leader".
	Name string
	// Namespace is the Kubernetes namespace holding the Lease. Defaults to
	// POD_NAMESPACE, then the in-cluster service account namespace, then
	// "default".
	Namespace string
	// APIServer is the Kubernetes API server base URL. Defaults to
	// https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT.
	APIServer string
	// Token is the bearer token for API authentication. When empty, TokenFile
	// is read.
	Token string
	// TokenFile is the path to the service account bearer token. Defaults to
	// /var/run/secrets/kubernetes.io/serviceaccount/token when Token is empty
	// and HTTPClient is nil.
	TokenFile string
	// CAFile is the path to the cluster CA bundle. Defaults to
	// /var/run/secrets/kubernetes.io/serviceaccount/ca.crt when HTTPClient is
	// nil.
	CAFile string
	// HTTPClient overrides the HTTP client used for API requests (primarily
	// for tests).
	HTTPClient *http.Client
	// Clock is injectable for tests. Defaults to RealClock.
	Clock Clock
}

type k8sLeaseObject struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   k8sObjectMeta `json:"metadata"`
	Spec       k8sLeaseSpec  `json:"spec"`
}

type k8sObjectMeta struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type k8sLeaseSpec struct {
	HolderIdentity       *string `json:"holderIdentity,omitempty"`
	LeaseDurationSeconds *int32  `json:"leaseDurationSeconds,omitempty"`
	AcquireTime          *string `json:"acquireTime,omitempty"`
	RenewTime            *string `json:"renewTime,omitempty"`
	LeaseTransitions     *int32  `json:"leaseTransitions,omitempty"`
}

// K8sLeaseBackend implements LeaseBackend against the Kubernetes
// coordination.k8s.io/v1 Lease API using optimistic concurrency
// (metadata.resourceVersion) and spec.leaseTransitions as the monotonic
// fencing epoch.
type K8sLeaseBackend struct {
	apiServer string
	namespace string
	name      string

	client *http.Client
	clock  Clock

	mu        sync.Mutex
	token     string
	tokenFile string
	caFile    string
}

// NewK8sLeaseBackend builds a Kubernetes LeaseBackend from cfg.
func NewK8sLeaseBackend(cfg K8sLeaseConfig) (*K8sLeaseBackend, error) {
	name := cfg.Name
	if name == "" {
		name = defaultK8sLeaseName
	}
	namespace := cfg.Namespace
	if namespace == "" {
		namespace = os.Getenv("POD_NAMESPACE")
	}
	if namespace == "" {
		if raw, err := os.ReadFile(defaultK8sNamespaceFile); err == nil {
			namespace = strings.TrimSpace(string(raw))
		}
	}
	if namespace == "" {
		namespace = "default"
	}

	apiServer := strings.TrimRight(cfg.APIServer, "/")
	if apiServer == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("kubernetes lease backend: APIServer is empty and KUBERNETES_SERVICE_HOST/PORT are unset")
		}
		apiServer = "https://" + net.JoinHostPort(host, port)
	}

	token := cfg.Token
	tokenFile := cfg.TokenFile
	if token == "" {
		if tokenFile == "" && cfg.HTTPClient == nil {
			tokenFile = defaultK8sTokenFile
		}
		if tokenFile != "" {
			raw, err := os.ReadFile(tokenFile)
			if err != nil {
				return nil, fmt.Errorf("kubernetes lease backend: reading token %s: %w", tokenFile, err)
			}
			token = strings.TrimSpace(string(raw))
		}
	}

	client := cfg.HTTPClient
	caFile := cfg.CAFile
	if client == nil {
		if caFile == "" {
			caFile = defaultK8sCAFile
		}
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caBytes, err := os.ReadFile(caFile); err == nil {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caBytes) {
				return nil, fmt.Errorf("kubernetes lease backend: invalid CA PEM in %s", caFile)
			}
			tlsCfg.RootCAs = pool
		} else if cfg.CAFile != "" {
			return nil, fmt.Errorf("kubernetes lease backend: reading CA %s: %w", caFile, err)
		}
		client = &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: tlsCfg,
			},
		}
	}

	clock := cfg.Clock
	if clock == nil {
		clock = RealClock{}
	}

	return &K8sLeaseBackend{
		apiServer: apiServer,
		namespace: namespace,
		name:      name,
		client:    client,
		clock:     clock,
		token:     token,
		tokenFile: tokenFile,
		caFile:    caFile,
	}, nil
}

func (b *K8sLeaseBackend) collectionURL() string {
	return fmt.Sprintf("%s/apis/coordination.k8s.io/v1/namespaces/%s/leases", b.apiServer, b.namespace)
}

func (b *K8sLeaseBackend) leaseURL() string {
	return b.collectionURL() + "/" + b.name
}

// Acquire creates or atomically takes over the Kubernetes Lease if it does not
// exist, has been released, or has expired.
func (b *K8sLeaseBackend) Acquire(ctx context.Context, holder string, ttl time.Duration) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()
	durSec := ttlToSeconds(ttl)

	existing, found, err := b.getLease(ctx)
	if err != nil {
		return LeaseRecord{}, false, err
	}

	if !found {
		epoch := int32(1)
		obj := b.buildLeaseObject("", holder, epoch, now, now, durSec)
		created, conflict, err := b.createLease(ctx, obj)
		if err != nil {
			return LeaseRecord{}, false, err
		}
		if conflict {
			return LeaseRecord{}, false, nil
		}
		return k8sLeaseToRecord(created), true, nil
	}

	current := k8sLeaseToRecord(existing)
	if current.Holder != "" && !current.Expired(now) {
		return LeaseRecord{}, false, nil
	}

	var prevEpoch int32
	if existing.Spec.LeaseTransitions != nil {
		prevEpoch = *existing.Spec.LeaseTransitions
	}
	nextEpoch := prevEpoch + 1
	obj := b.buildLeaseObject(existing.Metadata.ResourceVersion, holder, nextEpoch, now, now, durSec)
	updated, conflict, err := b.updateLease(ctx, obj)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if conflict {
		return LeaseRecord{}, false, nil
	}
	return k8sLeaseToRecord(updated), true, nil
}

// Renew refreshes renewTime on the Lease if holder and epoch still match.
func (b *K8sLeaseBackend) Renew(ctx context.Context, holder string, epoch uint64, ttl time.Duration) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := b.clock.Now().UTC()
	durSec := ttlToSeconds(ttl)

	existing, found, err := b.getLease(ctx)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if !found {
		return LeaseRecord{}, false, nil
	}
	current := k8sLeaseToRecord(existing)
	if current.Holder != holder || current.Epoch != epoch || current.Expired(now) {
		return LeaseRecord{}, false, nil
	}

	acquiredAt := current.AcquiredAt
	if acquiredAt.IsZero() {
		acquiredAt = now
	}
	obj := b.buildLeaseObject(existing.Metadata.ResourceVersion, holder, int32(epoch), acquiredAt, now, durSec)
	updated, conflict, err := b.updateLease(ctx, obj)
	if err != nil {
		return LeaseRecord{}, false, err
	}
	if conflict {
		return LeaseRecord{}, false, nil
	}
	return k8sLeaseToRecord(updated), true, nil
}

// Release clears holderIdentity and marks the lease expired while preserving
// leaseTransitions so the next leader receives a strictly higher epoch.
func (b *K8sLeaseBackend) Release(ctx context.Context, holder string, epoch uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	existing, found, err := b.getLease(ctx)
	if err != nil || !found {
		return err
	}
	current := k8sLeaseToRecord(existing)
	if current.Holder != holder || current.Epoch != epoch {
		return nil
	}

	now := b.clock.Now().UTC()
	obj := b.buildLeaseObject(existing.Metadata.ResourceVersion, "", int32(epoch), current.AcquiredAt, now, 0)
	_, _, err = b.updateLease(ctx, obj)
	return err
}

// Read returns the current Lease state from the Kubernetes API.
func (b *K8sLeaseBackend) Read(ctx context.Context) (LeaseRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	existing, found, err := b.getLease(ctx)
	if err != nil || !found {
		return LeaseRecord{}, false, err
	}
	rec := k8sLeaseToRecord(existing)
	if rec.Holder == "" {
		return LeaseRecord{}, false, nil
	}
	return rec, true, nil
}

func (b *K8sLeaseBackend) buildLeaseObject(rv, holder string, epoch int32, acquiredAt, renewedAt time.Time, durSec int32) k8sLeaseObject {
	acqStr := acquiredAt.UTC().Format(k8sMicroTimeFormat)
	renStr := renewedAt.UTC().Format(k8sMicroTimeFormat)
	return k8sLeaseObject{
		APIVersion: "coordination.k8s.io/v1",
		Kind:       "Lease",
		Metadata: k8sObjectMeta{
			Name:            b.name,
			Namespace:       b.namespace,
			ResourceVersion: rv,
		},
		Spec: k8sLeaseSpec{
			HolderIdentity:       &holder,
			LeaseDurationSeconds: &durSec,
			AcquireTime:          &acqStr,
			RenewTime:            &renStr,
			LeaseTransitions:     &epoch,
		},
	}
}

func (b *K8sLeaseBackend) getLease(ctx context.Context) (k8sLeaseObject, bool, error) {
	resp, body, err := b.doRequest(ctx, http.MethodGet, b.leaseURL(), nil)
	if err != nil {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease get: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		return k8sLeaseObject{}, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease get: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var obj k8sLeaseObject
	if err := json.Unmarshal(body, &obj); err != nil {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease decode: %w", err)
	}
	return obj, true, nil
}

func (b *K8sLeaseBackend) createLease(ctx context.Context, obj k8sLeaseObject) (k8sLeaseObject, bool, error) {
	return b.mutateLease(ctx, http.MethodPost, b.collectionURL(), obj)
}

func (b *K8sLeaseBackend) updateLease(ctx context.Context, obj k8sLeaseObject) (k8sLeaseObject, bool, error) {
	return b.mutateLease(ctx, http.MethodPut, b.leaseURL(), obj)
}

func (b *K8sLeaseBackend) mutateLease(ctx context.Context, method, url string, obj k8sLeaseObject) (k8sLeaseObject, bool, error) {
	payload, err := json.Marshal(obj)
	if err != nil {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease encode: %w", err)
	}
	resp, body, err := b.doRequest(ctx, method, url, payload)
	if err != nil {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease %s: %w", method, err)
	}
	if resp.StatusCode == http.StatusConflict {
		return k8sLeaseObject{}, true, nil
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease %s: HTTP %d: %s", method, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out k8sLeaseObject
	if err := json.Unmarshal(body, &out); err != nil {
		return k8sLeaseObject{}, false, fmt.Errorf("kubernetes lease decode: %w", err)
	}
	return out, false, nil
}

func (b *K8sLeaseBackend) setHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	if token := b.currentToken(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

func (b *K8sLeaseBackend) currentToken() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.token
}

func (b *K8sLeaseBackend) reloadAuth() (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	changed := false
	if b.tokenFile != "" {
		raw, err := os.ReadFile(b.tokenFile)
		if err != nil {
			return false, fmt.Errorf("reading token %s: %w", b.tokenFile, err)
		}
		token := strings.TrimSpace(string(raw))
		if token != b.token {
			b.token = token
			changed = true
		}
	}

	// Best-effort CA reload: when the CA file is configured and this client
	// uses a reloadable transport, refresh the root pool so rotated cluster CAs
	// are picked up without a restart.
	if b.caFile != "" {
		if transport, ok := b.client.Transport.(*http.Transport); ok && transport.TLSClientConfig != nil {
			if caBytes, err := os.ReadFile(b.caFile); err == nil {
				pool := x509.NewCertPool()
				if pool.AppendCertsFromPEM(caBytes) {
					transport.TLSClientConfig.RootCAs = pool
					changed = true
				}
			} else {
				return changed, fmt.Errorf("reading CA %s: %w", b.caFile, err)
			}
		}
	}
	return changed, nil
}

func (b *K8sLeaseBackend) doRequest(ctx context.Context, method, url string, payload []byte) (*http.Response, []byte, error) {
	resp, body, err := b.doRequestOnce(ctx, method, url, payload)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusUnauthorized {
		return resp, body, nil
	}

	reloaded, reloadErr := b.reloadAuth()
	if reloadErr != nil {
		return resp, body, fmt.Errorf("unauthorized and reload failed: %w (original status: 401)", reloadErr)
	}
	if !reloaded {
		return resp, body, nil
	}

	resp2, body2, err2 := b.doRequestOnce(ctx, method, url, payload)
	if err2 != nil {
		return nil, nil, err2
	}
	return resp2, body2, nil
}

func (b *K8sLeaseBackend) doRequestOnce(ctx context.Context, method, url string, payload []byte) (*http.Response, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		bodyReader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return nil, nil, err
	}
	b.setHeaders(req)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := b.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, nil, fmt.Errorf("reading response body: %w", err)
	}
	return resp, body, nil
}

func ttlToSeconds(ttl time.Duration) int32 {
	if ttl <= 0 {
		return 0
	}
	secs := int32(math.Ceil(ttl.Seconds()))
	if secs < 1 {
		return 1
	}
	return secs
}

func k8sLeaseToRecord(obj k8sLeaseObject) LeaseRecord {
	var rec LeaseRecord
	if obj.Spec.HolderIdentity != nil {
		rec.Holder = *obj.Spec.HolderIdentity
	}
	if obj.Spec.LeaseTransitions != nil && *obj.Spec.LeaseTransitions > 0 {
		rec.Epoch = uint64(*obj.Spec.LeaseTransitions)
	}
	if obj.Spec.AcquireTime != nil {
		if t, err := time.Parse(time.RFC3339Nano, *obj.Spec.AcquireTime); err == nil {
			rec.AcquiredAt = t.UTC()
		}
	}
	if obj.Spec.RenewTime != nil {
		if t, err := time.Parse(time.RFC3339Nano, *obj.Spec.RenewTime); err == nil {
			rec.RenewedAt = t.UTC()
		}
	}
	if !rec.RenewedAt.IsZero() && obj.Spec.LeaseDurationSeconds != nil {
		rec.ExpiresAt = rec.RenewedAt.Add(time.Duration(*obj.Spec.LeaseDurationSeconds) * time.Second)
	}
	return rec
}
