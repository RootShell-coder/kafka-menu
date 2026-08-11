package httpapi

import (
	"testing"
	"time"
)

func TestAttemptLimiterExpiresWindowsAndBoundsKeys(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	limiter := newAttemptLimiter(2, time.Minute, 1)
	if !limiter.Allow("first", now) || !limiter.Allow("first", now) || limiter.Allow("first", now) {
		t.Fatal("per-key attempt limit was not enforced")
	}
	if limiter.Allow("second", now) {
		t.Fatal("key capacity was not enforced")
	}
	if !limiter.Allow("second", now.Add(time.Minute)) {
		t.Fatal("expired limiter entry was not removed")
	}
}
