package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/httpapi"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const sessionCleanupInterval = time.Minute

type expiredSessionProvider interface {
	PruneExpiredSessions() []identity.ExpiredSession
}

type sessionSelectionCleaner interface {
	ClearSessionCluster(context.Context, string) error
}

func runSessionCleanup(ctx context.Context, timeout time.Duration, logger *slog.Logger, cleaner sessionSelectionCleaner, watchers *httpapi.SessionWatcherRegistry, providers ...expiredSessionProvider) {
	pending := make(map[string]identity.ExpiredSession)
	cleanup := func() {
		cleanupCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if err := cleanupExpiredSessions(cleanupCtx, cleaner, watchers, pending, providers...); err != nil && logger != nil {
			logger.Error("expired session cleanup failed", "error", err)
		}
	}
	cleanup()
	ticker := time.NewTicker(sessionCleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cleanup()
		}
	}
}

func cleanupExpiredSessions(ctx context.Context, cleaner sessionSelectionCleaner, watchers *httpapi.SessionWatcherRegistry, pending map[string]identity.ExpiredSession, providers ...expiredSessionProvider) error {
	for _, provider := range providers {
		if provider == nil {
			continue
		}
		for _, session := range provider.PruneExpiredSessions() {
			selectionID := storage.SessionClusterSelectionID(session.Principal.Source, session.AuditID)
			pending[selectionID] = session
		}
	}
	var cleanupErrors []error
	for selectionID := range pending {
		watchers.CancelSessionWithReason(selectionID, httpapi.WatchInvalidationSessionExpired)
		if cleaner == nil {
			delete(pending, selectionID)
			continue
		}
		if err := cleaner.ClearSessionCluster(ctx, selectionID); err != nil {
			cleanupErrors = append(cleanupErrors, fmt.Errorf("clear expired session selection %q: %w", selectionID, err))
			continue
		}
		delete(pending, selectionID)
	}
	return errors.Join(cleanupErrors...)
}
