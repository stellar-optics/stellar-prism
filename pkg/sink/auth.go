package sink

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
)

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
