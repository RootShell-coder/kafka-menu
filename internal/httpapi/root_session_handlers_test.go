package httpapi

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/platform"
)

func TestSecureCookieUsesTLSOrTrustedProxyMetadata(t *testing.T) {
	untrusted := httptest.NewRequest(http.MethodGet, "http://example.test", nil)
	untrusted.Header.Set("X-Forwarded-Proto", "https")
	if isSecureRequest(untrusted) {
		t.Fatal("untrusted forwarded proto marked request secure")
	}
	trusted := untrusted.WithContext(platform.WithRequestMetadata(untrusted.Context(), platform.RequestMetadata{Scheme: "https", TrustedProxy: true}))
	if !isSecureRequest(trusted) {
		t.Fatal("trusted forwarded HTTPS was not marked secure")
	}
	directTLS := httptest.NewRequest(http.MethodGet, "https://example.test", nil)
	directTLS.TLS = &tls.ConnectionState{}
	if !isSecureRequest(directTLS) {
		t.Fatal("direct TLS was not marked secure")
	}
}

func TestRootSessionStatusReportsUnavailableWhenPasswordIsMissing(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/root/session", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body RootSessionResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Available || body.Authenticated {
		t.Fatalf("unexpected root session status: %#v", body)
	}
}

func TestRootSessionLoginRejectsInvalidPassword(t *testing.T) {
	mux := http.NewServeMux()
	auditStore := &fakeAuditStore{}
	New(Options{RootSessions: newTestRootSessionManager(t, "secret"), Audit: auditStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewReader([]byte(`{"password":"wrong"}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusUnauthorized)
	}
	if len(response.Result().Cookies()) != 0 {
		t.Fatalf("login failure should not set cookies")
	}
	if len(auditStore.recorded) != 1 || auditStore.recorded[0].Success {
		t.Fatalf("expected failed login audit event, got %#v", auditStore.recorded)
	}
	if auditStore.recorded[0].RequestJSON != "" {
		t.Fatalf("password must not be stored in audit request payload")
	}
	if auditStore.recorded[0].PrincipalSource != "anonymous" || auditStore.recorded[0].PrincipalID != "root" {
		t.Fatalf("failed root login has wrong audit principal: %#v", auditStore.recorded[0])
	}
}

func TestRootSessionLoginRateLimitsBeforeAdditionalBcryptChecks(t *testing.T) {
	mux := http.NewServeMux()
	auditStore := &fakeAuditStore{}
	New(Options{RootSessions: newTestRootSessionManager(t, "secret"), Audit: auditStore}).Register(mux)

	for attempt := 1; attempt <= 6; attempt++ {
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewReader([]byte(`{"password":"wrong"}`)))
		request.RemoteAddr = "192.0.2.25:1234"
		addCSRF(t, mux, request)
		mux.ServeHTTP(response, request)
		want := http.StatusUnauthorized
		if attempt == 6 {
			want = http.StatusTooManyRequests
		}
		if response.Code != want {
			t.Fatalf("attempt %d status = %d, want %d", attempt, response.Code, want)
		}
	}
	if len(auditStore.recorded) != 5 {
		t.Fatalf("rate-limited request reached audit/password path: %#v", auditStore.recorded)
	}
}

func TestRootSessionLoginStatusEffectiveAccessAndLogout(t *testing.T) {
	mux := http.NewServeMux()
	auditStore := &fakeAuditStore{}
	New(Options{RootSessions: newTestRootSessionManager(t, "secret"), Audit: auditStore}).Register(mux)

	login := httptest.NewRecorder()
	loginRequest := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewReader([]byte(`{"password":"secret"}`)))
	addCSRF(t, mux, loginRequest)
	mux.ServeHTTP(login, loginRequest)

	if login.Code != http.StatusOK {
		t.Fatalf("login status = %d, want %d: %s", login.Code, http.StatusOK, login.Body.String())
	}
	cookies := login.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != identity.RootSessionCookieName || !cookies[0].HttpOnly {
		t.Fatalf("unexpected root session cookie: %#v", cookies)
	}

	status := httptest.NewRecorder()
	statusRequest := httptest.NewRequest(http.MethodGet, "/api/v1/root/session", nil)
	statusRequest.AddCookie(cookies[0])
	mux.ServeHTTP(status, statusRequest)
	var statusBody RootSessionResponse
	if err := json.Unmarshal(status.Body.Bytes(), &statusBody); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !statusBody.Available || !statusBody.Authenticated || statusBody.Principal.Source != "local-root" || statusBody.Group.ID != "root" {
		t.Fatalf("unexpected status body: %#v", statusBody)
	}
	if len(auditStore.recorded) != 1 || auditStore.recorded[0].PrincipalSource != "local-root" || auditStore.recorded[0].EffectiveGroupID != "root" || auditStore.recorded[0].SessionID == "" {
		t.Fatalf("unexpected successful root audit event: %#v", auditStore.recorded)
	}

	effective := httptest.NewRecorder()
	effectiveRequest := httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil)
	effectiveRequest.AddCookie(cookies[0])
	mux.ServeHTTP(effective, effectiveRequest)
	var effectiveBody EffectiveAccessResponse
	if err := json.Unmarshal(effective.Body.Bytes(), &effectiveBody); err != nil {
		t.Fatalf("decode effective access: %v", err)
	}
	if effectiveBody.Principal.Source != "local-root" || effectiveBody.Group.ID != "root" {
		t.Fatalf("root session should use root principal/group, got %#v", effectiveBody)
	}

	logout := httptest.NewRecorder()
	logoutRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/root/session", nil)
	logoutRequest.AddCookie(cookies[0])
	addCSRF(t, mux, logoutRequest)
	mux.ServeHTTP(logout, logoutRequest)
	if logout.Code != http.StatusOK {
		t.Fatalf("logout status = %d, want %d", logout.Code, http.StatusOK)
	}
	clearCookies := logout.Result().Cookies()
	if len(clearCookies) != 1 || clearCookies[0].MaxAge != -1 {
		t.Fatalf("logout should clear root cookie, got %#v", clearCookies)
	}
}

func newTestRootSessionManager(t *testing.T, password string) *identity.RootSessionManager {
	t.Helper()
	verifier, err := identity.NewRootPasswordVerifierFromPassword(password)
	if err != nil {
		t.Fatalf("create verifier: %v", err)
	}
	manager, err := identity.NewRootSessionManager(identity.RootSessionOptions{
		Verifier: verifier,
		Secret:   []byte("test-root-session-secret"),
		TTL:      time.Hour,
	})
	if err != nil {
		t.Fatalf("create session manager: %v", err)
	}
	return manager
}
