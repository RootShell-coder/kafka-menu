package main

import (
	"net/http"
	"strings"
)

const maxAPIRequestBodyBytes int64 = 1 << 20
const maxConnectPluginArchiveBytes int64 = 512 << 20

func requestBodyLimitMiddleware(next http.Handler, limit int64) http.Handler {
	if limit <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if shouldLimitRequestBody(r) {
			requestLimit := requestBodyLimit(r, limit)
			if r.ContentLength > requestLimit {
				writeServerError(w, r, http.StatusRequestEntityTooLarge, "request_too_large", "request body is too large")
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, requestLimit)
		}
		next.ServeHTTP(w, r)
	})
}

func requestBodyLimit(r *http.Request, defaultLimit int64) int64 {
	if r.Method == http.MethodPost && r.Header.Get("Content-Type") == "application/zip" &&
		strings.HasPrefix(r.URL.Path, "/api/v1/kafka-connect/catalog/") &&
		strings.HasSuffix(r.URL.Path, "/install/preview") {
		return maxConnectPluginArchiveBytes
	}
	return defaultLimit
}

func shouldLimitRequestBody(r *http.Request) bool {
	if r.Body == nil {
		return false
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
		return false
	}
	return isAPIRequest(r)
}

func isAPIRequest(r *http.Request) bool {
	return len(r.URL.Path) >= 5 && r.URL.Path[:5] == "/api/"
}
