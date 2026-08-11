package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequestIDMiddlewareUsesIncomingRequestID(t *testing.T) {
	var requestID string
	handler := requestIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID = requestIDFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set(requestIDHeader, "client-request-1")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if requestID != "client-request-1" {
		t.Fatalf("request ID = %q, want incoming request ID", requestID)
	}
	if response.Header().Get(requestIDHeader) != "client-request-1" {
		t.Fatalf("response request ID = %q, want incoming request ID", response.Header().Get(requestIDHeader))
	}
}

func TestRequestIDMiddlewareGeneratesMissingRequestID(t *testing.T) {
	var requestID string
	handler := requestIDMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID = requestIDFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if requestID == "" {
		t.Fatal("request ID should be generated")
	}
	if response.Header().Get(requestIDHeader) != requestID {
		t.Fatalf("response request ID = %q, want generated context ID %q", response.Header().Get(requestIDHeader), requestID)
	}
}

func TestNormalizedRequestIDRejectsUnsafeValues(t *testing.T) {
	for _, value := range []string{"bad id", "bad\nid", stringsOfLength(129)} {
		if normalizedRequestID(value) != "" {
			t.Fatalf("request ID %q should be rejected", value)
		}
	}
}

func stringsOfLength(length int) string {
	value := make([]byte, length)
	for i := range value {
		value[i] = 'a'
	}
	return string(value)
}
