package httpapi

import (
	"context"
	"errors"
	"sync"
)

const (
	WatchInvalidationSelectionChanged   = "selection_changed"
	WatchInvalidationClusterUnavailable = "cluster_unavailable"
	WatchInvalidationAccessRevoked      = "cluster_access_revoked"
	WatchInvalidationSessionExpired     = "session_expired"
	WatchInvalidationSessionEnded       = "session_ended"
)

type watchInvalidationError struct{ reason string }

func (e watchInvalidationError) Error() string { return e.reason }

type sessionWatcher struct {
	cancel          context.CancelCauseFunc
	sessionID       string
	principalSource string
	principalID     string
	clusterID       string
}

type SessionWatcherRegistry struct {
	mu       sync.Mutex
	nextID   uint64
	watchers map[uint64]sessionWatcher
}

func NewSessionWatcherRegistry() *SessionWatcherRegistry {
	return &SessionWatcherRegistry{watchers: make(map[uint64]sessionWatcher)}
}

func (r *SessionWatcherRegistry) Register(parent context.Context, sessionID, principalSource, principalID, clusterID string) (context.Context, func()) {
	if r == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancelCause(parent)
	r.mu.Lock()
	r.nextID++
	id := r.nextID
	r.watchers[id] = sessionWatcher{
		cancel: cancel, sessionID: sessionID, principalSource: principalSource,
		principalID: principalID, clusterID: clusterID,
	}
	r.mu.Unlock()
	return ctx, func() {
		r.mu.Lock()
		delete(r.watchers, id)
		r.mu.Unlock()
		cancel(context.Canceled)
	}
}

func (r *SessionWatcherRegistry) CancelSession(sessionID string) {
	r.CancelSessionWithReason(sessionID, WatchInvalidationSelectionChanged)
}

func (r *SessionWatcherRegistry) CancelSessionWithReason(sessionID, reason string) {
	r.cancelMatching(reason, func(watcher sessionWatcher) bool { return watcher.sessionID == sessionID })
}

func (r *SessionWatcherRegistry) CancelPrincipalCluster(principalSource, principalID, clusterID string) {
	r.cancelMatching(WatchInvalidationAccessRevoked, func(watcher sessionWatcher) bool {
		return watcher.principalSource == principalSource && watcher.principalID == principalID && watcher.clusterID == clusterID
	})
}

func (r *SessionWatcherRegistry) CancelPrincipal(principalSource, principalID string) {
	r.cancelMatching(WatchInvalidationAccessRevoked, func(watcher sessionWatcher) bool {
		return watcher.principalSource == principalSource && watcher.principalID == principalID
	})
}

func (r *SessionWatcherRegistry) CancelCluster(clusterID string) {
	r.cancelMatching(WatchInvalidationClusterUnavailable, func(watcher sessionWatcher) bool { return watcher.clusterID == clusterID })
}

func (r *SessionWatcherRegistry) cancelMatching(reason string, matches func(sessionWatcher) bool) {
	if r == nil {
		return
	}
	var cancels []context.CancelCauseFunc
	r.mu.Lock()
	for id, watcher := range r.watchers {
		if matches(watcher) {
			delete(r.watchers, id)
			cancels = append(cancels, watcher.cancel)
		}
	}
	r.mu.Unlock()
	for _, cancel := range cancels {
		cancel(watchInvalidationError{reason: reason})
	}
}

func watchInvalidationReason(ctx context.Context) string {
	var invalidation watchInvalidationError
	if errors.As(context.Cause(ctx), &invalidation) {
		return invalidation.reason
	}
	return ""
}
