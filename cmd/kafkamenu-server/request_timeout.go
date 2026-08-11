package main

import (
	"context"
	"net/http"
	"strings"
	"time"
)

func requestTimeoutMiddleware(next http.Handler, limit time.Duration) http.Handler {
	if limit <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isStreamingRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), limit)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func isStreamingRequest(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Path, "/api/v1/watch/")
}
