package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestParseTrustedProxiesAcceptsIPAndCIDR(t *testing.T) {
	config, err := parseTrustedProxies("127.0.0.1, 10.0.0.0/8, ::1/128")
	if err != nil {
		t.Fatalf("parse trusted proxies: %v", err)
	}

	for _, ip := range []string{"127.0.0.1", "10.2.3.4", "::1"} {
		if !config.trusts(ip) {
			t.Fatalf("trusted proxy config should trust %s", ip)
		}
	}
	if config.trusts("192.168.1.10") {
		t.Fatal("trusted proxy config should not trust 192.168.1.10")
	}
}

func TestParseTrustedProxiesRejectsInvalidValue(t *testing.T) {
	_, err := parseTrustedProxies("127.0.0.1, not-an-ip")
	if err == nil {
		t.Fatal("invalid trusted proxy value should fail")
	}
}

func TestTrustedProxyMiddlewareUsesForwardedHeadersFromTrustedProxy(t *testing.T) {
	config, err := parseTrustedProxies("10.0.0.0/8")
	if err != nil {
		t.Fatalf("parse trusted proxies: %v", err)
	}

	var metadata requestMetadata
	handler := trustedProxyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metadata = requestMetadataFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}), config)

	request := httptest.NewRequest(http.MethodGet, "http://internal/", nil)
	request.RemoteAddr = "10.1.2.3:12345"
	request.Host = "internal"
	request.Header.Set("X-Forwarded-For", "203.0.113.10, 10.1.2.3")
	request.Header.Set("X-Forwarded-Proto", "https")
	request.Header.Set("X-Forwarded-Host", "kafkamenu.example.local")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if !metadata.TrustedProxy {
		t.Fatal("request should be marked as coming through a trusted proxy")
	}
	if metadata.ClientIP != "203.0.113.10" {
		t.Fatalf("client IP = %q, want forwarded client", metadata.ClientIP)
	}
	if metadata.Scheme != "https" {
		t.Fatalf("scheme = %q, want https", metadata.Scheme)
	}
	if metadata.Host != "kafkamenu.example.local" {
		t.Fatalf("host = %q, want forwarded host", metadata.Host)
	}
}

func TestTrustedProxyMiddlewareIgnoresForwardedHeadersFromUntrustedProxy(t *testing.T) {
	config, err := parseTrustedProxies("10.0.0.0/8")
	if err != nil {
		t.Fatalf("parse trusted proxies: %v", err)
	}

	var metadata requestMetadata
	handler := trustedProxyMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metadata = requestMetadataFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}), config)

	request := httptest.NewRequest(http.MethodGet, "http://internal/", nil)
	request.RemoteAddr = "192.0.2.25:12345"
	request.Host = "internal"
	request.Header.Set("X-Forwarded-For", "203.0.113.10")
	request.Header.Set("X-Forwarded-Proto", "https")
	request.Header.Set("X-Forwarded-Host", "kafkamenu.example.local")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if metadata.TrustedProxy {
		t.Fatal("request should not be marked as coming through a trusted proxy")
	}
	if metadata.ClientIP != "192.0.2.25" {
		t.Fatalf("client IP = %q, want direct remote IP", metadata.ClientIP)
	}
	if metadata.Scheme != "http" {
		t.Fatalf("scheme = %q, want http", metadata.Scheme)
	}
	if metadata.Host != "internal" {
		t.Fatalf("host = %q, want request host", metadata.Host)
	}
}
