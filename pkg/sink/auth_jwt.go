package sink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

// JWKSConfig configures JWT verification against a JWKS endpoint or local JWKS file.
type JWKSConfig struct {
	JWKSURL         string
	Issuer          string
	Audience        string
	RefreshInterval time.Duration
	HTTPClient      *http.Client
}

// JWKSValidator verifies signed JWTs against a cached JSON Web Key Set.
type JWKSValidator struct {
	cfg    JWKSConfig
	client *http.Client

	mu        sync.RWMutex
	keys      jose.JSONWebKeySet
	fetchedAt time.Time
}

type prismJWTClaims struct {
	jwt.Claims
	ClientID         string   `json:"client_id"`
	AZP              string   `json:"azp"`
	Scope            string   `json:"scope"`
	AllowedContracts []string `json:"allowed_contracts"`
	AllowedTopics    []string `json:"allowed_topics"`
}

// NewJWKSValidator constructs a JWKSValidator. It does not fail if the remote
// endpoint is unreachable at startup, so prism can start before an IdP is ready.
func NewJWKSValidator(cfg JWKSConfig) (*JWKSValidator, error) {
	if strings.TrimSpace(cfg.JWKSURL) == "" {
		return nil, errors.New("jwks url is required")
	}
	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = 5 * time.Minute
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	return &JWKSValidator{cfg: cfg, client: client}, nil
}

// Verify parses, validates signature/expiry/issuer/audience, and extracts the
// AuthPrincipal from a compact JWT.
func (v *JWKSValidator) Verify(ctx context.Context, rawToken string) (*AuthPrincipal, error) {
	tok, err := jwt.ParseSigned(rawToken, []jose.SignatureAlgorithm{
		jose.RS256, jose.RS384, jose.RS512,
		jose.ES256, jose.ES384, jose.ES512,
		jose.EdDSA,
		jose.PS256, jose.PS384, jose.PS512,
	})
	if err != nil {
		return nil, fmt.Errorf("parse jwt: %w", err)
	}

	var kid string
	if len(tok.Headers) > 0 {
		kid = tok.Headers[0].KeyID
	}
	jwks, err := v.getKeys(ctx, kid)
	if err != nil {
		return nil, err
	}

	var claims prismJWTClaims
	verified := false
	candidates := jwks.Keys
	if kid != "" {
		candidates = jwks.Key(kid)
	}
	for _, k := range candidates {
		if err := tok.Claims(k.Key, &claims); err == nil {
			verified = true
			break
		}
	}
	if !verified {
		return nil, errors.New("jwt signature verification failed")
	}

	expected := jwt.Expected{
		Time:   time.Now(),
		Issuer: v.cfg.Issuer,
	}
	if v.cfg.Audience != "" {
		expected.AnyAudience = jwt.Audience{v.cfg.Audience}
	}
	if err := claims.Validate(expected); err != nil {
		return nil, fmt.Errorf("validate jwt claims: %w", err)
	}

	clientID := claims.Subject
	if clientID == "" {
		clientID = claims.ClientID
	}
	if clientID == "" {
		clientID = claims.AZP
	}
	if clientID == "" {
		clientID = "jwt-client"
	}

	return buildPrincipal(clientID, claims.AllowedContracts, claims.AllowedTopics), nil
}

func (v *JWKSValidator) getKeys(ctx context.Context, kid string) (jose.JSONWebKeySet, error) {
	v.mu.RLock()
	cached := v.keys
	fresh := time.Since(v.fetchedAt) < v.cfg.RefreshInterval && len(cached.Keys) > 0
	hasKid := kid == "" || len(cached.Key(kid)) > 0
	v.mu.RUnlock()

	if fresh && hasKid {
		return cached, nil
	}

	jwks, err := v.fetchKeys(ctx)
	if err != nil {
		if len(cached.Keys) > 0 {
			return cached, nil
		}
		return jose.JSONWebKeySet{}, err
	}

	v.mu.Lock()
	v.keys = jwks
	v.fetchedAt = time.Now()
	v.mu.Unlock()
	return jwks, nil
}

func (v *JWKSValidator) fetchKeys(ctx context.Context) (jose.JSONWebKeySet, error) {
	var data []byte
	var err error
	if strings.HasPrefix(v.cfg.JWKSURL, "file://") || !strings.Contains(v.cfg.JWKSURL, "://") {
		path := strings.TrimPrefix(v.cfg.JWKSURL, "file://")
		data, err = os.ReadFile(path)
		if err != nil {
			return jose.JSONWebKeySet{}, fmt.Errorf("read jwks file %s: %w", path, err)
		}
	} else {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.cfg.JWKSURL, nil)
		if err != nil {
			return jose.JSONWebKeySet{}, fmt.Errorf("build jwks request: %w", err)
		}
		resp, err := v.client.Do(req)
		if err != nil {
			return jose.JSONWebKeySet{}, fmt.Errorf("fetch jwks: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return jose.JSONWebKeySet{}, fmt.Errorf("fetch jwks: status %d", resp.StatusCode)
		}
		data, err = io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return jose.JSONWebKeySet{}, fmt.Errorf("read jwks body: %w", err)
		}
	}
	var jwks jose.JSONWebKeySet
	if err := json.Unmarshal(data, &jwks); err != nil {
		return jose.JSONWebKeySet{}, fmt.Errorf("decode jwks: %w", err)
	}
	return jwks, nil
}
