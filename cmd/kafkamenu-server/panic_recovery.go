package main

import (
	"log/slog"
	"net/http"
)

func panicRecoveryMiddleware(next http.Handler, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				if logger != nil {
					logger.ErrorContext(r.Context(), "http request panic recovered",
						"request_id", requestIDFromContext(r.Context()),
						"path", r.URL.Path,
						"panic", recovered,
					)
				}
				writeServerError(w, r, http.StatusInternalServerError, "internal_error", "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
