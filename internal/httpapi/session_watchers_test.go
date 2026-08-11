package httpapi

import (
	"context"
	"testing"
)

func TestSessionWatcherRegistryTargetsOnlyMatchingStreams(t *testing.T) {
	registry := NewSessionWatcherRegistry()
	ctxA, doneA := registry.Register(context.Background(), "session-a", "oidc", "alice", "cluster-a")
	defer doneA()
	ctxB, doneB := registry.Register(context.Background(), "session-b", "oidc", "alice", "cluster-b")
	defer doneB()
	ctxC, doneC := registry.Register(context.Background(), "session-c", "oidc", "bob", "cluster-a")
	defer doneC()

	registry.CancelSession("session-a")
	assertContextCanceled(t, ctxA, true)
	if reason := watchInvalidationReason(ctxA); reason != WatchInvalidationSelectionChanged {
		t.Fatalf("session invalidation reason = %q", reason)
	}
	assertContextCanceled(t, ctxB, false)
	assertContextCanceled(t, ctxC, false)

	registry.CancelPrincipalCluster("oidc", "alice", "cluster-b")
	assertContextCanceled(t, ctxB, true)
	if reason := watchInvalidationReason(ctxB); reason != WatchInvalidationAccessRevoked {
		t.Fatalf("access invalidation reason = %q", reason)
	}
	assertContextCanceled(t, ctxC, false)

	registry.CancelCluster("cluster-a")
	assertContextCanceled(t, ctxC, true)
	if reason := watchInvalidationReason(ctxC); reason != WatchInvalidationClusterUnavailable {
		t.Fatalf("cluster invalidation reason = %q", reason)
	}
}

func assertContextCanceled(t *testing.T, ctx context.Context, want bool) {
	t.Helper()
	select {
	case <-ctx.Done():
		if !want {
			t.Fatal("context was canceled unexpectedly")
		}
	default:
		if want {
			t.Fatal("context was not canceled")
		}
	}
}
