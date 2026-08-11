package main

import (
	"context"
	"errors"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/httpapi"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
)

type fakeExpiredSessionProvider struct {
	sessions []identity.ExpiredSession
}

func (f *fakeExpiredSessionProvider) PruneExpiredSessions() []identity.ExpiredSession {
	sessions := f.sessions
	f.sessions = nil
	return sessions
}

type fakeSessionSelectionCleaner struct {
	cleared []string
	err     error
}

func (f *fakeSessionSelectionCleaner) ClearSessionCluster(_ context.Context, sessionID string) error {
	f.cleared = append(f.cleared, sessionID)
	return f.err
}

func TestCleanupExpiredSessionsRetriesFailedStorageCleanup(t *testing.T) {
	provider := &fakeExpiredSessionProvider{sessions: []identity.ExpiredSession{{
		AuditID: "retry-session", Principal: identity.Principal{Source: "oidc", ID: "alice"},
	}}}
	cleaner := &fakeSessionSelectionCleaner{err: errors.New("database unavailable")}
	pending := make(map[string]identity.ExpiredSession)
	if err := cleanupExpiredSessions(context.Background(), cleaner, nil, pending, provider); err == nil {
		t.Fatal("cleanup failure was not returned")
	}
	if len(pending) != 1 {
		t.Fatalf("failed cleanup was not retained: %#v", pending)
	}
	cleaner.err = nil
	if err := cleanupExpiredSessions(context.Background(), cleaner, nil, pending, provider); err != nil {
		t.Fatalf("retry cleanup: %v", err)
	}
	if len(pending) != 0 || len(cleaner.cleared) != 2 {
		t.Fatalf("retry state: pending=%#v cleared=%#v", pending, cleaner.cleared)
	}
}

func TestCleanupExpiredSessionsClearsSelectionAndWatcher(t *testing.T) {
	provider := &fakeExpiredSessionProvider{sessions: []identity.ExpiredSession{{
		AuditID: "audit-session", Principal: identity.Principal{Source: "local-root", ID: "root"},
	}}}
	cleaner := &fakeSessionSelectionCleaner{}
	watchers := httpapi.NewSessionWatcherRegistry()
	watchCtx, unregister := watchers.Register(context.Background(), "local-root:audit-session", "local-root", "root", "cluster-a")
	defer unregister()

	pending := make(map[string]identity.ExpiredSession)
	if err := cleanupExpiredSessions(context.Background(), cleaner, watchers, pending, provider); err != nil {
		t.Fatalf("cleanup expired sessions: %v", err)
	}
	if len(cleaner.cleared) != 1 || cleaner.cleared[0] != "local-root:audit-session" {
		t.Fatalf("cleared selections = %#v", cleaner.cleared)
	}
	if len(pending) != 0 {
		t.Fatalf("successful cleanup remained pending: %#v", pending)
	}
	select {
	case <-watchCtx.Done():
	default:
		t.Fatal("expired session watcher was not canceled")
	}
}
