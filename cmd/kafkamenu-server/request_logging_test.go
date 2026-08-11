package main

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestLoggingMiddlewareWritesStructuredRequestLog(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))

	handler := trustedProxyMiddleware(
		requestIDMiddleware(
			requestLoggingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte("created"))
			}), logger),
		),
		trustedProxyConfig{},
	)

	request := httptest.NewRequest(http.MethodPost, "http://internal/api/v1/topics?secret=value", strings.NewReader(`{"password":"body-secret","value":"message-payload"}`))
	request.RemoteAddr = "192.0.2.15:1234"
	request.Header.Set(requestIDHeader, "req-123")
	request.Header.Set("Authorization", "Bearer header-secret")
	request.AddCookie(&http.Cookie{Name: "session", Value: "cookie-secret"})
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	logText := logs.String()
	for _, want := range []string{
		"msg=\"http request completed\"",
		"request_id=req-123",
		"method=POST",
		"path=/api/v1/topics",
		"status=201",
		"bytes=7",
		"client_ip=192.0.2.15",
		"scheme=http",
		"host=internal",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("log should contain %q, got %s", want, logText)
		}
	}
	for _, forbidden := range []string{"secret=value", "body-secret", "message-payload", "header-secret", "cookie-secret", "Authorization", "Cookie"} {
		if strings.Contains(logText, forbidden) {
			t.Fatalf("log should not contain %q, got %s", forbidden, logText)
		}
	}
}

func TestRequestLoggingMiddlewarePreservesFlusher(t *testing.T) {
	w := &flushTrackingWriter{header: make(http.Header)}
	handler := requestLoggingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("request logging writer does not implement http.Flusher")
		}
		_, _ = w.Write([]byte("event: snapshot\n\n"))
		flusher.Flush()
	}), nil)

	handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/watch/metadata", nil))
	if !w.flushed {
		t.Fatal("SSE response was not flushed through request logging middleware")
	}
}

type flushTrackingWriter struct {
	header  http.Header
	flushed bool
}

func (w *flushTrackingWriter) Header() http.Header { return w.header }
func (w *flushTrackingWriter) WriteHeader(int)     {}
func (w *flushTrackingWriter) Write(body []byte) (int, error) {
	return len(body), nil
}
func (w *flushTrackingWriter) Flush() { w.flushed = true }
