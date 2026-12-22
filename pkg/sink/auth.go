package sink

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

// DefaultServeTokenTTL is the default lifetime of a signed browser URL token.
const DefaultServeTokenTTL = 15 * time.Minute

// ScopedTokenClaims is the signed payload for short-lived browser URL tokens.
type ScopedTokenClaims struct {
	ExpiresAt int64  `json:"exp"`
	Scope     string `json:"scope,omitempty"`
}

// SignServeToken mints a short-lived HMAC-SHA256 signed URL token for browser
// EventSource and WebSocket clients.
func SignServeToken(secret, scope string, ttl time.Duration, now time.Time) (string, error) {
	if secret == "" {
		return "", errors.New("serve token: signing secret is required")
	}
	if ttl <= 0 {
		ttl = DefaultServeTokenTTL
	}
	claims := ScopedTokenClaims{
		ExpiresAt: now.Add(ttl).Unix(),
		Scope:     strings.TrimSpace(scope),
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payloadB64))
	sigB64 := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return payloadB64 + "." + sigB64, nil
}

// VerifyServeToken validates a signed URL token against secret, requiredScope,
// and the current time now.
func VerifyServeToken(secret, token, requiredScope string, now time.Time) bool {
	if secret == "" {
		return true
	}
	payloadB64, sigB64, ok := strings.Cut(strings.TrimSpace(token), ".")
	if !ok || payloadB64 == "" || sigB64 == "" {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payloadB64))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return false
	}
	var claims ScopedTokenClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return false
	}
	if now.Unix() > claims.ExpiresAt {
		return false
	}
	if claims.Scope != "" && claims.Scope != "*" && requiredScope != "" && !strings.EqualFold(claims.Scope, requiredScope) {
		return false
	}
	return true
}

// tokenEqual compares a presented bearer token with the configured one in
// constant time. Hashing first keeps the comparison independent of the token
// length. An empty configured token means authentication is disabled.
func tokenEqual(configured, presented string) bool {
	if configured == "" {
		return true
	}
	want := sha256.Sum256([]byte(configured))
	got := sha256.Sum256([]byte(presented))
	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

// bearerToken extracts the token from an Authorization header value.
// Only the "Bearer <token>" form is accepted.
func bearerToken(header string) string {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(header[len(prefix):])
}

// authorizedHTTP reports whether an HTTP request presents the configured
// bearer token. An empty configured token allows every request.
func authorizedHTTP(r *http.Request, configured string) bool {
	if configured == "" {
		return true
	}
	return tokenEqual(configured, bearerToken(r.Header.Get("Authorization")))
}

// authorizedSSE reports whether an SSE request is authorized via Authorization
// header or a valid signed URL token (?token=...).
func authorizedSSE(r *http.Request, configured string, now time.Time) bool {
	if authorizedHTTP(r, configured) {
		return true
	}
	if q := r.URL.Query().Get("token"); q != "" {
		return VerifyServeToken(configured, q, "sse", now)
	}
	return false
}

// authorizedWS reports whether a WebSocket upgrade request is authorized via
// Authorization header, Sec-WebSocket-Protocol ("prism-bearer.<token>" or
// "Bearer <token>"), or a signed URL token (?token=...).
func authorizedWS(r *http.Request, configured string, now time.Time) (bool, string) {
	if authorizedHTTP(r, configured) {
		return true, ""
	}
	for _, rawProto := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, proto := range strings.Split(rawProto, ",") {
			proto = strings.TrimSpace(proto)
			if proto == "" {
				continue
			}
			if tok, ok := strings.CutPrefix(proto, "prism-bearer."); ok && tokenEqual(configured, tok) {
				return true, proto
			}
			if tok := bearerToken(proto); tok != "" && tokenEqual(configured, tok) {
				return true, proto
			}
		}
	}
	if q := r.URL.Query().Get("token"); q != "" {
		if VerifyServeToken(configured, q, "ws", now) {
			return true, ""
		}
	}
	return false, ""
}

// OriginAllowed reports whether origin is permitted by allowed.
// Non-browser requests with an empty Origin header are always allowed.
func OriginAllowed(origin string, allowed []string) bool {
	if origin == "" {
		return true
	}
	normOrigin := normalizeOrigin(origin)
	for _, entry := range allowed {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		if trimmed == "*" || strings.EqualFold(normOrigin, normalizeOrigin(trimmed)) {
			return true
		}
	}
	return false
}

func normalizeOrigin(origin string) string {
	return strings.TrimRight(strings.TrimSpace(origin), "/")
}

func rejectHTTP(w http.ResponseWriter, onReject func()) {
	if onReject != nil {
		onReject()
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="prism"`)
	http.Error(w, "unauthorized", http.StatusUnauthorized)
}

func authenticateHTTP(w http.ResponseWriter, r *http.Request, legacyToken string, onReject func(), auth *Authenticator, transport string) (*AuthPrincipal, bool) {
	if auth != nil && auth.Enabled() {
		p, err := auth.Authenticate(r.Context(), bearerToken(r.Header.Get("Authorization")), transport, r.RemoteAddr)
		if err != nil {
			if errors.Is(err, ErrRateLimited) {
				rejectHTTPWithStatus(w, http.StatusTooManyRequests, "rate limit exceeded", nil)
				return nil, false
			}
			rejectHTTP(w, onReject)
			return nil, false
		}
		return p, true
	}
	if !authorizedHTTP(r, legacyToken) {
		rejectHTTP(w, onReject)
		return nil, false
	}
	return nil, true
}

func authenticateSSE(w http.ResponseWriter, r *http.Request, legacyToken string, onReject func(), auth *Authenticator) (*AuthPrincipal, bool) {
	if auth != nil && auth.Enabled() {
		return authenticateHTTP(w, r, legacyToken, onReject, auth, "sse")
	}
	if !authorizedSSE(r, legacyToken, time.Now()) {
		rejectHTTP(w, onReject)
		return nil, false
	}
	return nil, true
}

func authenticateWS(w http.ResponseWriter, r *http.Request, legacyToken string, onReject func(), auth *Authenticator) (*AuthPrincipal, string, bool) {
	if auth != nil && auth.Enabled() {
		p, ok := authenticateHTTP(w, r, legacyToken, onReject, auth, "ws")
		return p, "", ok
	}
	ok, subprotocol := authorizedWS(r, legacyToken, time.Now())
	if !ok {
		rejectHTTP(w, onReject)
		return nil, "", false
	}
	return nil, subprotocol, true
}

func rejectForbidden(w http.ResponseWriter, onReject func()) {
	if onReject != nil {
		onReject()
	}
	http.Error(w, "forbidden origin", http.StatusForbidden)
}
