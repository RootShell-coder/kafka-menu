package httpapi

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
)

func TestRootPasswordRotationRequiresRootAndInvalidatesCurrentSession(t *testing.T) {
	verifier, _ := identity.NewRootPasswordVerifierFromPassword("old-password")
	manager, _ := identity.NewRootSessionManager(identity.RootSessionOptions{
		Verifier:        verifier,
		Secret:          []byte("root-rotation-handler-test-secret"),
		TTL:             time.Hour,
		PersistVerifier: func(string) error { return nil },
	})
	auditStore := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{RootSessions: manager, Audit: auditStore}).Register(mux)

	login := httptest.NewRecorder()
	loginRequest := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewBufferString(`{"password":"old-password"}`))
	addCSRF(t, mux, loginRequest)
	mux.ServeHTTP(login, loginRequest)
	if login.Code != http.StatusOK {
		t.Fatalf("login status=%d body=%s", login.Code, login.Body.String())
	}
	cookie := login.Result().Cookies()[0]

	rotation := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/root/session", bytes.NewBufferString(`{"current_password":"old-password","new_password":"new-password-123"}`))
	request.AddCookie(cookie)
	addCSRF(t, mux, request)
	mux.ServeHTTP(rotation, request)
	if rotation.Code != http.StatusOK {
		t.Fatalf("rotation status=%d body=%s", rotation.Code, rotation.Body.String())
	}
	if _, valid := manager.Session(cookie.Value); valid {
		t.Fatal("rotation kept the initiating session valid")
	}
	last := auditStore.recorded[len(auditStore.recorded)-1]
	if last.Operation != "identity.root.password.rotate" || !last.Success || last.RequestJSON != "" {
		t.Fatalf("unexpected rotation audit: %#v", last)
	}
}

func TestRootPasswordRotationFailureAuditExcludesCredentials(t *testing.T) {
	verifier, _ := identity.NewRootPasswordVerifierFromPassword("old-password")
	manager, _ := identity.NewRootSessionManager(identity.RootSessionOptions{
		Verifier: verifier, Secret: []byte("root-rotation-failure-test-secret"), TTL: time.Hour,
		PersistVerifier: func(string) error { return nil },
	})
	auditStore := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{RootSessions: manager, Audit: auditStore}).Register(mux)
	login := httptest.NewRecorder()
	loginRequest := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", bytes.NewBufferString(`{"password":"old-password"}`))
	addCSRF(t, mux, loginRequest)
	mux.ServeHTTP(login, loginRequest)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/root/session", bytes.NewBufferString(`{"current_password":"wrong-password","new_password":"new-password-123"}`))
	request.AddCookie(login.Result().Cookies()[0])
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	last := auditStore.recorded[len(auditStore.recorded)-1]
	if last.Operation != "identity.root.password.rotate" || last.Success || last.RequestJSON != "" || last.ErrorMessage != "invalid current root credentials" {
		t.Fatalf("unexpected failure audit: %#v", last)
	}
}
