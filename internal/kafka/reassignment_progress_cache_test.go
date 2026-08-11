package kafka

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestReassignmentProgressCacheExpiresAndCopiesSlices(t *testing.T) {
	cache := newReassignmentProgressCache(time.Second)
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)
	input := []BrokerLogDirectoryReplica{{BrokerID: 1, Topic: "orders", SizeBytes: 100}}
	cache.set("local", now, input)
	input[0].SizeBytes = 200

	got, capturedAt, ok := cache.get("local", now.Add(500*time.Millisecond))
	if !ok || got[0].SizeBytes != 100 || !capturedAt.Equal(now) {
		t.Fatalf("cached replicas = %#v, ok=%v", got, ok)
	}
	got[0].SizeBytes = 300
	again, capturedAt, ok := cache.get("local", now.Add(750*time.Millisecond))
	if !ok || again[0].SizeBytes != 100 {
		t.Fatalf("cache leaked returned mutation: %#v, ok=%v", again, ok)
	}
	if !capturedAt.Equal(now) {
		t.Fatalf("cached capture time = %v, want %v", capturedAt, now)
	}
	if _, _, ok := cache.get("local", now.Add(time.Second)); ok {
		t.Fatal("expired cache entry remained available")
	}
}

func TestReassignmentProgressCacheSerializesLoadsPerCluster(t *testing.T) {
	cache := newReassignmentProgressCache(time.Second)
	firstUnlock := cache.lockLoad("local")
	var entered atomic.Bool
	started := make(chan struct{})
	done := make(chan struct{})
	go func() {
		close(started)
		unlock := cache.lockLoad("local")
		entered.Store(true)
		unlock()
		close(done)
	}()
	<-started
	time.Sleep(20 * time.Millisecond)
	if entered.Load() {
		t.Fatal("second load entered before first load released")
	}
	firstUnlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("second load did not enter after release")
	}
}
