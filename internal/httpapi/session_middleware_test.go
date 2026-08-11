package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
)

func TestSessionMiddlewareRequiresLoginWhenRootAuthenticationIsConfigured(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		RootSessions: newTestRootSessionManager(t, "secret"),
		Clusters:     newFakeClusterStore(),
	}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusUnauthorized, response.Body.String())
	}
	var body ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body.Error.Code != "authentication_required" {
		t.Fatalf("error code = %q, want authentication_required", body.Error.Code)
	}
}

func TestSessionMiddlewareAllowsRootLoginAndAttachesPrincipal(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{RootSessions: newTestRootSessionManager(t, "secret")}).Register(mux)

	loginRequest := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewReader([]byte(`{"password":"secret"}`)))
	addCSRF(t, mux, loginRequest)
	loginResponse := httptest.NewRecorder()
	mux.ServeHTTP(loginResponse, loginRequest)
	if loginResponse.Code != http.StatusOK {
		t.Fatalf("login status = %d, want %d: %s", loginResponse.Code, http.StatusOK, loginResponse.Body.String())
	}
	rootCookie := responseCookie(loginResponse, identity.RootSessionCookieName)
	if rootCookie == nil {
		t.Fatal("root session cookie was not set")
	}

	effectiveRequest := httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil)
	effectiveRequest.AddCookie(rootCookie)
	effectiveResponse := httptest.NewRecorder()
	mux.ServeHTTP(effectiveResponse, effectiveRequest)
	if effectiveResponse.Code != http.StatusOK {
		t.Fatalf("effective access status = %d, want %d: %s", effectiveResponse.Code, http.StatusOK, effectiveResponse.Body.String())
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(effectiveResponse.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode effective access: %v", err)
	}
	if body.Principal.Source != "local-root" || body.Principal.ID != "root" || body.Group.ID != "root" {
		t.Fatalf("unexpected authenticated principal: %#v group=%#v", body.Principal, body.Group)
	}
}

func responseCookie(response *httptest.ResponseRecorder, name string) *http.Cookie {
	for _, cookie := range response.Result().Cookies() {
		if cookie.Name == name {
			return cookie
		}
	}
	return nil
}
