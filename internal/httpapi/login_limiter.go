package httpapi

import (
	"net/http"
	"sync"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/platform"
)

type attemptWindow struct {
	count   int
	resetAt time.Time
}

type attemptLimiter struct {
	mu         sync.Mutex
	limit      int
	window     time.Duration
	maxEntries int
	entries    map[string]attemptWindow
}

func newAttemptLimiter(limit int, window time.Duration, maxEntries int) *attemptLimiter {
	return &attemptLimiter{limit: limit, window: window, maxEntries: maxEntries, entries: make(map[string]attemptWindow)}
}

func (l *attemptLimiter) Allow(key string, now time.Time) bool {
	if l == nil || key == "" {
		return false
	}
	now = now.UTC()
	l.mu.Lock()
	defer l.mu.Unlock()
	for candidate, entry := range l.entries {
		if !entry.resetAt.After(now) {
			delete(l.entries, candidate)
		}
	}
	entry, ok := l.entries[key]
	if !ok {
		if len(l.entries) >= l.maxEntries {
			return false
		}
		entry.resetAt = now.Add(l.window)
	}
	if entry.count >= l.limit {
		return false
	}
	entry.count++
	l.entries[key] = entry
	return true
}

func (l *attemptLimiter) Reset(key string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	delete(l.entries, key)
	l.mu.Unlock()
}

func loginRateKey(r *http.Request) string {
	if metadata := platform.RequestMetadataFromContext(r.Context()); metadata.ClientIP != "" {
		return metadata.ClientIP
	}
	return directRemoteAddress(r.RemoteAddr)
}

func allowLoginAttempt(w http.ResponseWriter, r *http.Request, byIP, global *attemptLimiter) bool {
	now := time.Now().UTC()
	if !global.Allow("global", now) || !byIP.Allow(loginRateKey(r), now) {
		w.Header().Set("Retry-After", "60")
		writeAPIError(w, http.StatusTooManyRequests, "login_rate_limited", "too many login attempts")
		return false
	}
	return true
}
