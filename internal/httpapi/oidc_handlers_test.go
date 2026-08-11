package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/platform"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestOIDCCallbackRegistersPrincipalAndRequiresLocalAssignment(t *testing.T) {
	mux := http.NewServeMux()
	oidcSessions := newFakeOIDCSessions()
	accessStore := &fakeAccessStore{}
	auditStore := &fakeAuditStore{}
	New(Options{OIDCSessions: oidcSessions, Access: accessStore, Audit: auditStore}).Register(mux)

	loginResponse := httptest.NewRecorder()
	mux.ServeHTTP(loginResponse, httptest.NewRequest(http.MethodGet, "/auth/oidc/login", nil))
	flowCookie := responseCookie(loginResponse, oidcFlowCookieName)
	callbackRequest := httptest.NewRequest(http.MethodGet, "/auth/oidc/callback?state=state-1&code=code-1", nil)
	callbackRequest.AddCookie(flowCookie)
	callbackResponse := httptest.NewRecorder()
	mux.ServeHTTP(callbackResponse, callbackRequest)
	if callbackResponse.Code != http.StatusFound || callbackResponse.Header().Get("Location") != "/" {
		t.Fatalf("callback status/location = %d %q", callbackResponse.Code, callbackResponse.Header().Get("Location"))
	}
	sessionCookie := responseCookie(callbackResponse, identity.OIDCSessionCookieName)
	if sessionCookie == nil || len(accessStore.principals) != 1 || accessStore.principals[0].ID != "subject-1" {
		t.Fatalf("callback did not persist principal or cookie: cookie=%#v principals=%#v", sessionCookie, accessStore.principals)
	}
	if len(auditStore.recorded) != 1 || auditStore.recorded[0].Operation != "identity.oidc.login" || auditStore.recorded[0].PrincipalUsername != "alice" || auditStore.recorded[0].SessionID != "audit-session-1" {
		t.Fatalf("unexpected OIDC login audit: %#v", auditStore.recorded)
	}

	deniedRequest := httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil)
	deniedRequest.AddCookie(sessionCookie)
	deniedResponse := httptest.NewRecorder()
	mux.ServeHTTP(deniedResponse, deniedRequest)
	if deniedResponse.Code != http.StatusForbidden {
		t.Fatalf("unassigned status = %d, want %d: %s", deniedResponse.Code, http.StatusForbidden, deniedResponse.Body.String())
	}
	var denied ErrorResponse
	if err := json.Unmarshal(deniedResponse.Body.Bytes(), &denied); err != nil || denied.Error.Code != "assignment_required" {
		t.Fatalf("unexpected unassigned response: body=%#v err=%v", denied, err)
	}

	accessStore.assignments = append(accessStore.assignments, storage.UserGroupAssignment{PrincipalSource: testOIDCSource, PrincipalID: "subject-1", GroupID: "guest"})
	allowedRequest := httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil)
	allowedRequest.AddCookie(sessionCookie)
	allowedResponse := httptest.NewRecorder()
	mux.ServeHTTP(allowedResponse, allowedRequest)
	if allowedResponse.Code != http.StatusOK {
		t.Fatalf("assigned status = %d, want %d: %s", allowedResponse.Code, http.StatusOK, allowedResponse.Body.String())
	}
	var effective EffectiveAccessResponse
	if err := json.Unmarshal(allowedResponse.Body.Bytes(), &effective); err != nil {
		t.Fatalf("decode effective response: %v", err)
	}
	if effective.Principal.Source != testOIDCSource || effective.Principal.ID != "subject-1" || !strings.HasPrefix(effective.Group.ID, "effective:") {
		t.Fatalf("unexpected effective OIDC access: %#v", effective)
	}

	bootstrapRequest := httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil)
	bootstrapRequest.AddCookie(sessionCookie)
	bootstrapResponse := httptest.NewRecorder()
	mux.ServeHTTP(bootstrapResponse, bootstrapRequest)
	if bootstrapResponse.Code != http.StatusOK {
		t.Fatalf("guest bootstrap status = %d, want %d: %s", bootstrapResponse.Code, http.StatusOK, bootstrapResponse.Body.String())
	}
	var bootstrap BootstrapResponse
	if err := json.Unmarshal(bootstrapResponse.Body.Bytes(), &bootstrap); err != nil {
		t.Fatalf("decode guest bootstrap: %v", err)
	}
	if !bootstrap.Capabilities.CanRead || bootstrap.Capabilities.CanWrite || bootstrap.Capabilities.CanManageClusters || bootstrap.Capabilities.CanViewAudit {
		t.Fatalf("unexpected guest bootstrap capabilities: %#v", bootstrap.Capabilities)
	}

	auditRequest := httptest.NewRequest(http.MethodGet, "/api/v1/watch/audit", nil)
	auditRequest.AddCookie(sessionCookie)
	auditRequest = auditRequest.WithContext(platform.WithRequestMetadata(auditRequest.Context(), platform.RequestMetadata{RequestID: "request-denied-1", ClientIP: "192.0.2.20"}))
	auditResponse := httptest.NewRecorder()
	mux.ServeHTTP(auditResponse, auditRequest)
	if auditResponse.Code != http.StatusForbidden {
		t.Fatalf("guest audit status = %d, want %d", auditResponse.Code, http.StatusForbidden)
	}
	lastAudit := auditStore.recorded[len(auditStore.recorded)-1]
	if lastAudit.Operation != "authorization.denied" || lastAudit.PrincipalID != "subject-1" || !strings.HasPrefix(lastAudit.EffectiveGroupID, "effective:") || lastAudit.Capability != "audit.view" || lastAudit.DecisionCode != "missing_capability" || lastAudit.RequestID != "request-denied-1" || lastAudit.RemoteAddress != "192.0.2.20" {
		t.Fatalf("unexpected capability denial audit: %#v", lastAudit)
	}
}

func TestOIDCCallbackRejectsVerifiedEmailCollision(t *testing.T) {
	mux := http.NewServeMux()
	oidcSessions := newFakeOIDCSessions()
	accessStore := &fakeAccessStore{err: storage.ErrIdentityEmailConflict}
	New(Options{OIDCSessions: oidcSessions, Access: accessStore, Audit: &fakeAuditStore{}}).Register(mux)

	loginResponse := httptest.NewRecorder()
	mux.ServeHTTP(loginResponse, httptest.NewRequest(http.MethodGet, "/auth/oidc/login", nil))
	request := httptest.NewRequest(http.MethodGet, "/auth/oidc/callback?state=state-1&code=code-1", nil)
	request.AddCookie(responseCookie(loginResponse, oidcFlowCookieName))
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "already registered") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if responseCookie(response, identity.OIDCSessionCookieName) != nil {
		t.Fatal("email collision must not create a browser session")
	}
}

func TestOIDCLoginStatusAndLogout(t *testing.T) {
	mux := http.NewServeMux()
	oidcSessions := newFakeOIDCSessions()
	accessStore := &fakeAccessStore{assignments: []storage.UserGroupAssignment{{PrincipalSource: testOIDCSource, PrincipalID: "subject-1", GroupID: "user"}}}
	New(Options{OIDCSessions: oidcSessions, Access: accessStore}).Register(mux)

	loginResponse := httptest.NewRecorder()
	mux.ServeHTTP(loginResponse, httptest.NewRequest(http.MethodGet, "/auth/oidc/login", nil))
	if loginResponse.Code != http.StatusFound || loginResponse.Header().Get("Location") != "http://issuer.test/authorize" {
		t.Fatalf("login redirect = %d %q", loginResponse.Code, loginResponse.Header().Get("Location"))
	}

	statusRequest := httptest.NewRequest(http.MethodGet, "/api/v1/oidc/session", nil)
	statusRequest.AddCookie(&http.Cookie{Name: identity.OIDCSessionCookieName, Value: "signed-session"})
	statusResponse := httptest.NewRecorder()
	mux.ServeHTTP(statusResponse, statusRequest)
	var status OIDCSessionResponse
	if err := json.Unmarshal(statusResponse.Body.Bytes(), &status); err != nil {
		t.Fatalf("decode OIDC status: %v", err)
	}
	if !status.Available || !status.Authenticated || !status.Assigned || !strings.HasPrefix(status.Group.ID, "effective:") {
		t.Fatalf("unexpected OIDC status: %#v", status)
	}

	logoutRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/oidc/session", nil)
	logoutRequest.AddCookie(&http.Cookie{Name: identity.OIDCSessionCookieName, Value: "signed-session"})
	addCSRF(t, mux, logoutRequest)
	logoutResponse := httptest.NewRecorder()
	mux.ServeHTTP(logoutResponse, logoutRequest)
	if logoutResponse.Code != http.StatusOK || !oidcSessions.loggedOut {
		t.Fatalf("logout status=%d loggedOut=%v: %s", logoutResponse.Code, oidcSessions.loggedOut, logoutResponse.Body.String())
	}
	var logout OIDCSessionResponse
	if err := json.Unmarshal(logoutResponse.Body.Bytes(), &logout); err != nil || logout.LogoutURL != "http://issuer.test/logout" {
		t.Fatalf("unexpected logout response: %#v err=%v", logout, err)
	}
}

type fakeOIDCSessions struct {
	session   identity.OIDCSession
	loggedOut bool
}

func newFakeOIDCSessions() *fakeOIDCSessions {
	return &fakeOIDCSessions{session: identity.OIDCSession{
		AuditID:           "audit-session-1",
		Principal:         identity.Principal{Source: testOIDCSource, ID: "subject-1"},
		PreferredUsername: "alice",
		Email:             "alice@example.test",
		ExpiresAt:         time.Now().Add(time.Hour),
	}}
}

func (f *fakeOIDCSessions) Available() bool { return true }

func (f *fakeOIDCSessions) BeginLogin() (string, string, error) {
	return "http://issuer.test/authorize", "signed-state", nil
}

func (f *fakeOIDCSessions) CompleteLogin(context.Context, string, string, string) (identity.OIDCSession, string, error) {
	return f.session, "signed-session", nil
}

func (f *fakeOIDCSessions) Session(value string) (identity.OIDCSession, bool) {
	return f.session, value == "signed-session" && !f.loggedOut
}

func (f *fakeOIDCSessions) Logout(string) bool {
	f.loggedOut = true
	return true
}
func (f *fakeOIDCSessions) ActiveSessions(principal identity.Principal) int {
	if f.session.Principal == principal {
		return 1
	}
	return 0
}
func (f *fakeOIDCSessions) RevokePrincipalSessions(principal identity.Principal) int {
	if f.session.Principal == principal {
		f.session = identity.OIDCSession{}
		return 1
	}
	return 0
}

func (f *fakeOIDCSessions) ProviderLogoutURL() string { return "http://issuer.test/logout" }
