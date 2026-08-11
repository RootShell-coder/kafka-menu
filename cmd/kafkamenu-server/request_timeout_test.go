package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRequestTimeoutMiddlewareAddsContextDeadline(t *testing.T) {
	var hasDeadline bool
	handler := requestTimeoutMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
		w.WriteHeader(http.StatusNoContent)
	}), time.Second)
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if !hasDeadline {
		t.Fatal("request context should have a deadline")
	}
}

func TestRequestTimeoutMiddlewareCanBeDisabled(t *testing.T) {
	var hasDeadline bool
	handler := requestTimeoutMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
		w.WriteHeader(http.StatusNoContent)
	}), 0)
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if hasDeadline {
		t.Fatal("request context should not have a middleware deadline")
	}
}

func TestRequestTimeoutMiddlewareSkipsWatcherStreams(t *testing.T) {
	var hasDeadline bool
	handler := requestTimeoutMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hasDeadline = r.Context().Deadline()
		w.WriteHeader(http.StatusNoContent)
	}), time.Second)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/watch/metadata", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if hasDeadline {
		t.Fatal("watcher stream context should not get the request timeout middleware deadline")
	}
}
