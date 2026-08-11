package main

import (
	"log/slog"
	"net/http"
	"time"
)

type responseMetricsWriter struct {
	http.ResponseWriter
	status int
	bytes  int
}

func requestLoggingMiddleware(next http.Handler, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := &responseMetricsWriter{ResponseWriter: w, status: http.StatusOK}
		started := time.Now()
		next.ServeHTTP(recorder, r)

		if logger == nil {
			return
		}

		metadata := requestMetadataFromContext(r.Context())
		logger.InfoContext(r.Context(), "http request completed",
			"request_id", requestIDFromContext(r.Context()),
			"method", r.Method,
			"path", r.URL.Path,
			"status", recorder.status,
			"bytes", recorder.bytes,
			"duration_ms", time.Since(started).Milliseconds(),
			"client_ip", metadata.ClientIP,
			"scheme", metadata.Scheme,
			"host", metadata.Host,
			"trusted_proxy", metadata.TrustedProxy,
		)
	})
}

func (w *responseMetricsWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseMetricsWriter) Write(body []byte) (int, error) {
	n, err := w.ResponseWriter.Write(body)
	w.bytes += n
	return n, err
}

func (w *responseMetricsWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *responseMetricsWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
