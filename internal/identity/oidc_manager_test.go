package identity

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"golang.org/x/oauth2"
)

func TestOIDCSessionManagerCompletesPKCEFlowAndExpiresSession(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	issuer := newTestOIDCIssuer(t, &now, "kafkamenu-web")
	defer issuer.Close()
	transport := &tokenTrackingTransport{base: http.DefaultTransport}

	manager, err := NewOIDCSessionManager(context.Background(), OIDCOptions{
		IssuerURL:        issuer.reportedIssuer,
		DiscoveryURL:     issuer.URL,
		AuthorizationURL: issuer.URL + "/authorize",
		ClientID:         "kafkamenu-web",
		RedirectURL:      "http://localhost:18080/auth/oidc/callback",
		PostLogoutURL:    "http://localhost:18080/",
		SessionSecret:    []byte("test-oidc-session-secret"),
		SessionTTL:       time.Hour,
		HTTPClient:       &http.Client{Transport: transport, Timeout: time.Second},
		IncludeEmail:     true,
		Now:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("new OIDC manager: %v", err)
	}

	loginURL, signedState, err := manager.BeginLogin()
	if err != nil {
		t.Fatalf("begin login: %v", err)
	}
	parsed, err := url.Parse(loginURL)
	if err != nil {
		t.Fatalf("parse login URL: %v", err)
	}
	state := parsed.Query().Get("state")
	issuer.nonce = parsed.Query().Get("nonce")
	issuer.challenge = parsed.Query().Get("code_challenge")
	if state == "" || issuer.nonce == "" || issuer.challenge == "" || parsed.Query().Get("code_challenge_method") != "S256" {
		t.Fatalf("login URL is missing state/nonce/PKCE: %s", loginURL)
	}

	session, signedID, err := manager.CompleteLogin(context.Background(), state, "valid-code", signedState)
	if err != nil {
		t.Fatalf("complete login: %v", err)
	}
	if session.Principal.Source != OIDCPrincipalSource(issuer.reportedIssuer) || session.Principal.ID != "subject-1" || session.PreferredUsername != "alice" || session.Email != "alice@example.test" || session.AuditID == "" {
		t.Fatalf("unexpected OIDC session: %#v", session)
	}
	if transport.tokenRequests != 1 {
		t.Fatalf("token requests through configured HTTP client = %d, want 1", transport.tokenRequests)
	}
	if !session.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("session expiry = %v, want independent one-hour session", session.ExpiresAt)
	}
	if _, ok := manager.Session(signedID); !ok {
		t.Fatal("signed OIDC session was not accepted")
	}
	if _, _, err := manager.CompleteLogin(context.Background(), state, "valid-code", signedState); err != ErrOIDCFlowInvalid {
		t.Fatalf("reused state error = %v, want ErrOIDCFlowInvalid", err)
	}

	now = session.ExpiresAt.Add(time.Second)
	if _, ok := manager.Session(signedID); ok {
		t.Fatal("expired OIDC session was accepted")
	}
	expired := manager.PruneExpiredSessions()
	if len(expired) != 1 || expired[0].AuditID != session.AuditID || expired[0].Principal != session.Principal {
		t.Fatalf("expired sessions = %#v", expired)
	}
	if again := manager.PruneExpiredSessions(); len(again) != 0 {
		t.Fatalf("expired session reported twice: %#v", again)
	}
}

func TestOIDCSessionManagerRequiresEmailByDefault(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	issuer := newTestOIDCIssuer(t, &now, "kafkamenu-web")
	defer issuer.Close()
	manager, err := NewOIDCSessionManager(context.Background(), OIDCOptions{
		IssuerURL: issuer.reportedIssuer, DiscoveryURL: issuer.URL,
		AuthorizationURL: issuer.URL + "/authorize", ClientID: "kafkamenu-web",
		RedirectURL:   "http://localhost:18080/auth/oidc/callback",
		SessionSecret: []byte("test-oidc-session-secret"), Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("new OIDC manager: %v", err)
	}
	loginURL, signedState, err := manager.BeginLogin()
	if err != nil {
		t.Fatalf("begin login: %v", err)
	}
	parsed, _ := url.Parse(loginURL)
	issuer.nonce = parsed.Query().Get("nonce")
	issuer.challenge = parsed.Query().Get("code_challenge")
	if !strings.Contains(" "+parsed.Query().Get("scope")+" ", " email ") {
		t.Fatalf("email scope is missing: %q", parsed.Query().Get("scope"))
	}
	session, _, err := manager.CompleteLogin(context.Background(), parsed.Query().Get("state"), "valid-code", signedState)
	if err != nil {
		t.Fatalf("complete login: %v", err)
	}
	if session.Email != "alice@example.test" {
		t.Fatalf("mandatory email = %q", session.Email)
	}
}

func TestOIDCSessionManagerBoundsAndExpiresLoginFlows(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	issuer := newTestOIDCIssuer(t, &now, "kafkamenu-web")
	defer issuer.Close()
	manager, err := NewOIDCSessionManager(context.Background(), OIDCOptions{
		IssuerURL: issuer.reportedIssuer, DiscoveryURL: issuer.URL,
		AuthorizationURL: issuer.URL + "/authorize", ClientID: "kafkamenu-web",
		RedirectURL:   "http://localhost:18080/auth/oidc/callback",
		SessionSecret: []byte("test-oidc-session-secret"), MaxFlows: 1,
		FlowTTL: time.Minute, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("new OIDC manager: %v", err)
	}
	if _, _, err := manager.BeginLogin(); err != nil {
		t.Fatalf("first flow: %v", err)
	}
	if _, _, err := manager.BeginLogin(); err != ErrOIDCCapacity {
		t.Fatalf("capacity error = %v, want %v", err, ErrOIDCCapacity)
	}
	now = now.Add(time.Minute)
	if _, _, err := manager.BeginLogin(); err != nil {
		t.Fatalf("flow capacity was not released after expiry: %v", err)
	}
}

func TestOIDCSessionManagerCountsAndRevokesPrincipalSessions(t *testing.T) {
	now := time.Date(2026, 7, 16, 12, 0, 0, 0, time.UTC)
	principal := Principal{Source: "oidc:test", ID: "alice"}
	manager := &OIDCSessionManager{now: func() time.Time { return now }, sessions: map[string]OIDCSession{
		"one":   {Principal: principal, ExpiresAt: now.Add(time.Hour)},
		"two":   {Principal: principal, ExpiresAt: now.Add(time.Hour)},
		"other": {Principal: Principal{Source: "oidc:test", ID: "bob"}, ExpiresAt: now.Add(time.Hour)},
	}}
	if count := manager.ActiveSessions(principal); count != 2 {
		t.Fatalf("active sessions = %d", count)
	}
	if revoked := manager.RevokePrincipalSessions(principal); revoked != 2 || manager.ActiveSessions(principal) != 0 || len(manager.sessions) != 1 {
		t.Fatalf("revoked=%d sessions=%#v", revoked, manager.sessions)
	}
}

type tokenTrackingTransport struct {
	base          http.RoundTripper
	tokenRequests int
}

func (t *tokenTrackingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Path == "/token" {
		t.tokenRequests++
	}
	return t.base.RoundTrip(request)
}

func TestOIDCSessionManagerRejectsInvalidTokenClaims(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*testOIDCIssuer)
	}{
		{name: "audience", mutate: func(issuer *testOIDCIssuer) { issuer.clientID = "another-client" }},
		{name: "expiry", mutate: func(issuer *testOIDCIssuer) { issuer.tokenLifetime = -time.Minute }},
		{name: "nonce", mutate: func(issuer *testOIDCIssuer) { issuer.tokenNonce = "wrong-nonce" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
			issuer := newTestOIDCIssuer(t, &now, "kafkamenu-web")
			defer issuer.Close()
			manager, err := NewOIDCSessionManager(context.Background(), OIDCOptions{
				IssuerURL:        issuer.reportedIssuer,
				DiscoveryURL:     issuer.URL,
				AuthorizationURL: issuer.URL + "/authorize",
				ClientID:         "kafkamenu-web",
				RedirectURL:      "http://localhost:18080/auth/oidc/callback",
				SessionSecret:    []byte("test-oidc-session-secret"),
				Now:              func() time.Time { return now },
			})
			if err != nil {
				t.Fatalf("new OIDC manager: %v", err)
			}
			loginURL, signedState, err := manager.BeginLogin()
			if err != nil {
				t.Fatalf("begin login: %v", err)
			}
			parsed, _ := url.Parse(loginURL)
			issuer.nonce = parsed.Query().Get("nonce")
			issuer.challenge = parsed.Query().Get("code_challenge")
			state := parsed.Query().Get("state")
			tc.mutate(issuer)
			if _, _, err := manager.CompleteLogin(context.Background(), state, "valid-code", signedState); err == nil {
				t.Fatalf("invalid %s token was accepted", tc.name)
			}
		})
	}
}

type testOIDCIssuer struct {
	*httptest.Server
	key            *rsa.PrivateKey
	now            *time.Time
	clientID       string
	nonce          string
	challenge      string
	reportedIssuer string
	tokenLifetime  time.Duration
	tokenNonce     string
}

func newTestOIDCIssuer(t *testing.T, now *time.Time, clientID string) *testOIDCIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate OIDC test key: %v", err)
	}
	issuer := &testOIDCIssuer{key: key, now: now, clientID: clientID, tokenLifetime: 5 * time.Minute}
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	issuer.Server = server
	issuer.reportedIssuer = "http://localhost:18081/realms/kafkamenu"
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, map[string]any{
			"issuer":                                issuer.reportedIssuer,
			"authorization_endpoint":                server.URL + "/authorize",
			"token_endpoint":                        server.URL + "/token",
			"jwks_uri":                              server.URL + "/keys",
			"end_session_endpoint":                  server.URL + "/logout",
			"id_token_signing_alg_values_supported": []string{"RS256"},
		})
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test-key", Algorithm: string(jose.RS256), Use: "sig"}}})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		verifier := r.Form.Get("code_verifier")
		if r.Form.Get("code") != "valid-code" || r.Form.Get("client_id") != "kafkamenu-web" || oauth2.S256ChallengeFromVerifier(verifier) != issuer.challenge {
			http.Error(w, "invalid code or verifier", http.StatusBadRequest)
			return
		}
		idToken := issuer.signIDToken(t)
		writeTestJSON(w, map[string]any{
			"access_token": "discarded-access-token",
			"token_type":   "Bearer",
			"expires_in":   300,
			"id_token":     idToken,
		})
	})
	return issuer
}

func (i *testOIDCIssuer) signIDToken(t *testing.T) string {
	t.Helper()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: i.key}, (&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "test-key"))
	if err != nil {
		t.Fatalf("new OIDC signer: %v", err)
	}
	nonce := i.nonce
	if i.tokenNonce != "" {
		nonce = i.tokenNonce
	}
	raw, err := jwt.Signed(signer).Claims(jwt.Claims{
		Issuer:   i.reportedIssuer,
		Subject:  "subject-1",
		Audience: jwt.Audience{i.clientID},
		Expiry:   jwt.NewNumericDate(i.now.Add(i.tokenLifetime)),
		IssuedAt: jwt.NewNumericDate(*i.now),
	}).Claims(map[string]any{
		"nonce":              nonce,
		"preferred_username": "alice",
		"email":              "alice@example.test",
		"email_verified":     true,
	}).Serialize()
	if err != nil {
		t.Fatalf("sign OIDC token: %v", err)
	}
	return raw
}

func writeTestJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
