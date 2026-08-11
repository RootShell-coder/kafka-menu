package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthAndReadinessEndpoints(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{})

	for _, path := range []string{"/healthz", "/readyz"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		response := httptest.NewRecorder()

		handler.ServeHTTP(response, request)

		if response.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want %d", path, response.Code, http.StatusOK)
		}
		if response.Body.String() != "ok\n" {
			t.Fatalf("%s body = %q, want ok", path, response.Body.String())
		}
	}
}

func TestRootEndpointReturnsWebShell(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{})
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	if !strings.Contains(response.Body.String(), "Kafka Menu") {
		t.Fatalf("root body should contain web shell title")
	}
}

func TestStaticModuleAssetsAreServed(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{})

	for _, tc := range []struct {
		path    string
		content string
	}{
		{path: "/js/main.js", content: "/api/v1/bootstrap"},
		{path: "/styles.css", content: ":root"},
		{path: "/styles.css", content: ".app-shell"},
		{path: "/styles.css", content: ".nav-button"},
	} {
		request := httptest.NewRequest(http.MethodGet, tc.path, nil)
		response := httptest.NewRecorder()

		handler.ServeHTTP(response, request)

		if response.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want %d", tc.path, response.Code, http.StatusOK)
		}
		if !strings.Contains(response.Body.String(), tc.content) {
			t.Fatalf("%s body should contain %q", tc.path, tc.content)
		}
	}
}

func TestUnknownAPIPathReturnsJSONEnvelope(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{})
	request := httptest.NewRequest(http.MethodGet, "/api/v1/missing", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNotFound)
	}
	if response.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("content type = %q, want JSON", response.Header().Get("Content-Type"))
	}
	var body serverErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body.Error.Code != "not_found" {
		t.Fatalf("error code = %q, want not_found", body.Error.Code)
	}
}

func TestHealthEndpointRejectsUnsafeMethod(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{})
	request := httptest.NewRequest(http.MethodPost, "/healthz", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
	if response.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("Allow = %q, want GET, HEAD", response.Header().Get("Allow"))
	}
}

func TestReadinessEndpointFailsWhenDatabasePingFails(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{
		Readiness: readinessDependencies{Database: fakeReadinessDatabase{err: errors.New("db down")}},
	})
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
}

func TestReadinessEndpointFailsWhenRequiredDependencyFails(t *testing.T) {
	handler := newHandler(serverConfig{Version: "test"}, serverDependencies{
		Readiness: readinessDependencies{Checks: []readinessCheck{func(context.Context) error {
			return errors.New("kafka down")
		}}},
	})
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
}

type fakeReadinessDatabase struct {
	err error
}

func (f fakeReadinessDatabase) PingContext(context.Context) error {
	return f.err
}
