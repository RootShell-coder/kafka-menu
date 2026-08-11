package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestBodyLimitMiddlewareRejectsOversizedAPIRequest(t *testing.T) {
	handler := requestBodyLimitMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), 4)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/import", strings.NewReader("12345"))
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusRequestEntityTooLarge)
	}
	var body serverErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body.Error.Code != "request_too_large" {
		t.Fatalf("error code = %q, want request_too_large", body.Error.Code)
	}
}

func TestRequestBodyLimitMiddlewareLeavesNonAPIRequestAlone(t *testing.T) {
	var called bool
	handler := requestBodyLimitMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}), 4)
	request := httptest.NewRequest(http.MethodPost, "/form", strings.NewReader("12345"))
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if !called {
		t.Fatal("non-API request should reach next handler")
	}
}

func TestRequestBodyLimitMiddlewareAllowsBoundedPluginZIP(t *testing.T) {
	called := false
	handler := requestBodyLimitMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}), 4)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/vendor/plugin/install/preview?version=1.0.0", strings.NewReader("12345"))
	request.Header.Set("Content-Type", "application/zip")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent || !called {
		t.Fatalf("plugin ZIP request status = %d, called = %v", response.Code, called)
	}
}

func TestRequestBodyLimitMiddlewareDoesNotBroadenOtherContentTypes(t *testing.T) {
	handler := requestBodyLimitMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), 4)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/vendor/plugin/install/preview", strings.NewReader("12345"))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("non-ZIP request status = %d, want %d", response.Code, http.StatusRequestEntityTooLarge)
	}
}
