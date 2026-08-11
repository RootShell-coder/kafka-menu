package main

import (
	"context"
	"net/http"
	"time"
)

type readinessDatabase interface {
	PingContext(context.Context) error
}

type readinessDependencies struct {
	Database readinessDatabase
	Checks   []readinessCheck
	Timeout  time.Duration
}

type readinessCheck func(context.Context) error

func readinessHandler(deps readinessDependencies) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !allowReadMethod(w, r) {
			return
		}
		if deps.Database != nil {
			if err := runReadinessCheck(r.Context(), deps.Timeout, deps.Database.PingContext); err != nil {
				http.Error(w, "not ready\n", http.StatusServiceUnavailable)
				return
			}
		}
		for _, check := range deps.Checks {
			if check != nil && runReadinessCheck(r.Context(), deps.Timeout, check) != nil {
				http.Error(w, "not ready\n", http.StatusServiceUnavailable)
				return
			}
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	}
}

func runReadinessCheck(ctx context.Context, timeout time.Duration, check readinessCheck) error {
	ctx, cancel := context.WithTimeout(ctx, readinessTimeout(timeout))
	defer cancel()
	return check(ctx)
}

func readinessTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 2 * time.Second
	}
	return timeout
}
