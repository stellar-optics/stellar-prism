package sink

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/fsnotify/fsnotify"
	"go.yaml.in/yaml/v3"
	"golang.org/x/time/rate"

	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// AuthOutcome classifies an authentication/authorization check for metrics.
type AuthOutcome string

const (
	AuthOutcomeAllowed     AuthOutcome = "allowed"
	AuthOutcomeRejected    AuthOutcome = "rejected"
	AuthOutcomeRateLimited AuthOutcome = "rate_limited"
	AuthOutcomeForbidden   AuthOutcome = "forbidden"
)

// ErrRateLimited is returned when a client exceeds its configured request rate.
var ErrRateLimited = errors.New("rate limit exceeded")

// ErrForbidden is returned when a client requests a contract or topic outside its scope.
var ErrForbidden = errors.New("forbidden: outside token scope")

// TokenEntry defines one consumer credential in the serve token file.
type TokenEntry struct {
	ID               string   `json:"id" yaml:"id"`
	SecretHash       string   `json:"secret_hash" yaml:"secret_hash"`
	AllowedContracts []string `json:"allowed_contracts" yaml:"allowed_contracts"`
	AllowedTopics    []string `json:"allowed_topics" yaml:"allowed_topics"`
	RateLimitPerSec  float64  `json:"rate_limit_per_sec" yaml:"rate_limit_per_sec"`
	Burst            int      `json:"burst" yaml:"burst"`
	Disabled         bool     `json:"disabled,omitempty" yaml:"disabled,omitempty"`
}

type tokenFileDoc struct {
	Tokens []TokenEntry `json:"tokens" yaml:"tokens"`
}

// AuthPrincipal represents an authenticated consumer and its authorization scopes.
type AuthPrincipal struct {
	ClientID         string
	AllowedContracts map[string]struct{}
	AllowedTopics    []string
}

// AllowRecord reports whether the principal is authorized to receive r.
func (p *AuthPrincipal) AllowRecord(r stream.Record) bool {
	if p == nil {
		return true
	}
	if len(p.AllowedContracts) == 0 && len(p.AllowedTopics) == 0 {
		return true
	}
	if r.Event == nil {
		return false
	}
	if len(p.AllowedContracts) > 0 {
		if _, ok := p.AllowedContracts[r.Event.ContractID]; !ok {
			return false
		}
	}
	if len(p.AllowedTopics) > 0 {
		for _, segment := range r.Event.TopicXDR {
			for _, allowed := range p.AllowedTopics {
				if stream.TopicSegmentMatches(segment, allowed) {
					return true
				}
			}
		}
		return false
	}
	return true
}

// AllowContract reports whether the principal may subscribe to contractID.
func (p *AuthPrincipal) AllowContract(contractID string) bool {
	if p == nil || len(p.AllowedContracts) == 0 {
		return true
	}
	_, ok := p.AllowedContracts[contractID]
	return ok
}

// AllowTopic reports whether the principal may subscribe to topic.
func (p *AuthPrincipal) AllowTopic(topic string) bool {
	if p == nil || len(p.AllowedTopics) == 0 {
		return true
	}
	for _, allowed := range p.AllowedTopics {
		if allowed == topic {
			return true
		}
	}
	return false
}

type compiledToken struct {
	id         string
	secretHash [32]byte
	principal  *AuthPrincipal
	rps        float64
	burst      int
}

// AuthenticatorConfig configures multi-token, scoped, and JWT authentication
// for served SSE, WebSocket, and gRPC endpoints.
type AuthenticatorConfig struct {
	SharedToken string
	TokenFile   string
	JWKS        JWKSConfig
	OnReject    func()
	OnAuth      func(clientID, transport string, outcome AuthOutcome)
	OnClientLog func(clientID, transport, remoteAddr string)
	OnReloadErr func(err error)
}

// Authenticator verifies bearer tokens against a static shared token, a
// hot-reloaded token file, and/or a JWKS endpoint, enforcing per-client rate
// limits and contract/topic scopes.
type Authenticator struct {
	cfg      AuthenticatorConfig
	jwt      *JWKSValidator
	mu       sync.RWMutex
	tokens   []compiledToken
	limiters map[string]*rate.Limiter
}

// NewAuthenticator constructs an Authenticator and loads any configured token
// file immediately.
func NewAuthenticator(cfg AuthenticatorConfig) (*Authenticator, error) {
	a := &Authenticator{
		cfg:      cfg,
		limiters: make(map[string]*rate.Limiter),
	}
	if cfg.TokenFile != "" {
		if err := a.Reload(); err != nil {
			return nil, err
		}
	}
	if cfg.JWKS.JWKSURL != "" {
		v, err := NewJWKSValidator(cfg.JWKS)
		if err != nil {
			return nil, err
		}
		a.jwt = v
	}
	return a, nil
}

// Enabled reports whether any authentication mechanism is configured.
func (a *Authenticator) Enabled() bool {
	if a == nil {
		return false
	}
	return a.cfg.SharedToken != "" || a.cfg.TokenFile != "" || a.jwt != nil
}

// Reload re-reads and validates the configured token file atomically.
func (a *Authenticator) Reload() error {
	if a == nil || a.cfg.TokenFile == "" {
		return nil
	}
	data, err := os.ReadFile(a.cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("read token file %s: %w", a.cfg.TokenFile, err)
	}
	entries, err := parseTokenFile(a.cfg.TokenFile, data)
	if err != nil {
		return fmt.Errorf("parse token file %s: %w", a.cfg.TokenFile, err)
	}
	compiled := make([]compiledToken, 0, len(entries))
	seenIDs := make(map[string]struct{}, len(entries))
	for i, e := range entries {
		id := strings.TrimSpace(e.ID)
		if id == "" {
			return fmt.Errorf("token entry %d: id is required", i)
		}
		if _, dup := seenIDs[id]; dup {
			return fmt.Errorf("token entry %q: duplicate id", id)
		}
		seenIDs[id] = struct{}{}
		if e.Disabled {
			continue
		}
		digest, err := parseSHA256Hex(e.SecretHash)
		if err != nil {
			return fmt.Errorf("token entry %q: %w", id, err)
		}
		p := buildPrincipal(id, e.AllowedContracts, e.AllowedTopics)
		burst := e.Burst
		if burst <= 0 && e.RateLimitPerSec > 0 {
			burst = max(1, int(math.Ceil(e.RateLimitPerSec)))
		}
		compiled = append(compiled, compiledToken{
			id:         id,
			secretHash: digest,
			principal:  p,
			rps:        e.RateLimitPerSec,
			burst:      burst,
		})
	}

	a.mu.Lock()
	a.tokens = compiled
	// Reset limiters so updated rate limits take effect immediately and
	// removed clients do not retain stale state.
	clear(a.limiters)
	a.mu.Unlock()
	return nil
}

// Watch reloads the token file on filesystem changes and SIGHUP until ctx is
// cancelled.
func (a *Authenticator) Watch(ctx context.Context) {
	if a == nil || a.cfg.TokenFile == "" {
		return
	}
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		if a.cfg.OnReloadErr != nil {
			a.cfg.OnReloadErr(fmt.Errorf("token file watcher: %w", err))
		}
		return
	}
	defer func() { _ = watcher.Close() }()

	absPath, err := filepath.Abs(a.cfg.TokenFile)
	if err != nil {
		absPath = a.cfg.TokenFile
	}
	dir := filepath.Dir(absPath)
	base := filepath.Base(absPath)
	if err := watcher.Add(dir); err != nil {
		if a.cfg.OnReloadErr != nil {
			a.cfg.OnReloadErr(fmt.Errorf("watch token dir %s: %w", dir, err))
		}
		return
	}

	sighup := notifySIGHUP()
	defer stopSignal(sighup)

	for {
		select {
		case <-ctx.Done():
			return
		case <-sighup:
			if err := a.Reload(); err != nil && a.cfg.OnReloadErr != nil {
				a.cfg.OnReloadErr(err)
			}
		case ev, ok := <-watcher.Events:
			if !ok {
				return
			}
			if filepath.Base(ev.Name) != base {
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Chmod) != 0 {
				if err := a.Reload(); err != nil && a.cfg.OnReloadErr != nil {
					a.cfg.OnReloadErr(err)
				}
			}
		case werr, ok := <-watcher.Errors:
			if !ok {
				return
			}
			if a.cfg.OnReloadErr != nil {
				a.cfg.OnReloadErr(werr)
			}
		}
	}
}

// Authenticate validates a raw bearer token for the given transport and
// remoteAddr, enforcing per-client rate limits and recording metrics/logs.
func (a *Authenticator) Authenticate(ctx context.Context, token, transport, remoteAddr string) (*AuthPrincipal, error) {
	if !a.Enabled() {
		return nil, nil
	}
	if token == "" {
		a.recordOutcome("", transport, AuthOutcomeRejected)
		return nil, errors.New("missing bearer token")
	}

	// 1. Check token file entries (constant-time comparison across all entries).
	a.mu.RLock()
	entries := a.tokens
	a.mu.RUnlock()

	presentedHash := sha256.Sum256([]byte(token))
	var matched *compiledToken
	for i := range entries {
		if subtle.ConstantTimeCompare(entries[i].secretHash[:], presentedHash[:]) == 1 {
			matched = &entries[i]
		}
	}
	if matched != nil {
		if !a.allowRate(matched.id, matched.rps, matched.burst) {
			a.recordOutcome(matched.id, transport, AuthOutcomeRateLimited)
			return nil, ErrRateLimited
		}
		a.recordOutcome(matched.id, transport, AuthOutcomeAllowed)
		a.logClient(matched.id, transport, remoteAddr)
		return matched.principal, nil
	}

	// 2. Check legacy shared token if configured.
	if a.cfg.SharedToken != "" && tokenEqual(a.cfg.SharedToken, token) {
		p := &AuthPrincipal{ClientID: "default"}
		a.recordOutcome(p.ClientID, transport, AuthOutcomeAllowed)
		a.logClient(p.ClientID, transport, remoteAddr)
		return p, nil
	}

	// 3. Check JWT / JWKS if configured.
	if a.jwt != nil {
		p, err := a.jwt.Verify(ctx, token)
		if err == nil {
			a.recordOutcome(p.ClientID, transport, AuthOutcomeAllowed)
			a.logClient(p.ClientID, transport, remoteAddr)
			return p, nil
		}
	}

	a.recordOutcome("", transport, AuthOutcomeRejected)
	return nil, errors.New("invalid bearer token")
}

// RecordForbidden records a scope-violation rejection for clientID.
func (a *Authenticator) RecordForbidden(clientID, transport string) {
	if a == nil {
		return
	}
	if a.cfg.OnAuth != nil {
		a.cfg.OnAuth(clientID, transport, AuthOutcomeForbidden)
	}
}

func (a *Authenticator) recordOutcome(clientID, transport string, outcome AuthOutcome) {
	if outcome == AuthOutcomeRejected && a.cfg.OnReject != nil {
		a.cfg.OnReject()
	}
	if a.cfg.OnAuth != nil {
		a.cfg.OnAuth(clientID, transport, outcome)
	}
}

func (a *Authenticator) logClient(clientID, transport, remoteAddr string) {
	if a.cfg.OnClientLog != nil {
		a.cfg.OnClientLog(clientID, transport, remoteAddr)
	}
}

func (a *Authenticator) allowRate(clientID string, rps float64, burst int) bool {
	if rps <= 0 {
		return true
	}
	a.mu.Lock()
	lim, ok := a.limiters[clientID]
	if !ok {
		lim = rate.NewLimiter(rate.Limit(rps), max(1, burst))
		a.limiters[clientID] = lim
	}
	a.mu.Unlock()
	return lim.Allow()
}

func parseTokenFile(path string, data []byte) ([]TokenEntry, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, nil
	}
	var doc tokenFileDoc
	ext := strings.ToLower(filepath.Ext(path))
	if ext == ".json" || strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal(data, &doc); err != nil {
			return nil, err
		}
		return doc.Tokens, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []TokenEntry
		if err := json.Unmarshal(data, &list); err != nil {
			return nil, err
		}
		return list, nil
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	if doc.Tokens != nil {
		return doc.Tokens, nil
	}
	var list []TokenEntry
	if err := yaml.Unmarshal(data, &list); err == nil && len(list) > 0 {
		return list, nil
	}
	return doc.Tokens, nil
}

func parseSHA256Hex(raw string) ([32]byte, error) {
	var out [32]byte
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "sha256:")
	b, err := hex.DecodeString(s)
	if err != nil {
		return out, fmt.Errorf("invalid secret_hash hex: %w", err)
	}
	if len(b) != sha256.Size {
		return out, fmt.Errorf("secret_hash must be 32-byte sha256 hex, got %d bytes", len(b))
	}
	copy(out[:], b)
	return out, nil
}

func buildPrincipal(clientID string, contracts, topics []string) *AuthPrincipal {
	p := &AuthPrincipal{ClientID: clientID}
	if len(contracts) > 0 {
		p.AllowedContracts = make(map[string]struct{}, len(contracts))
		for _, c := range contracts {
			c = strings.TrimSpace(c)
			if c != "" {
				p.AllowedContracts[c] = struct{}{}
			}
		}
	}
	for _, t := range topics {
		t = strings.TrimSpace(t)
		if t != "" {
			p.AllowedTopics = append(p.AllowedTopics, t)
		}
	}
	return p
}

func rejectHTTPWithStatus(w http.ResponseWriter, status int, msg string, onReject func()) {
	if status == http.StatusUnauthorized && onReject != nil {
		onReject()
	}
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer realm="prism"`)
	}
	http.Error(w, msg, status)
}
