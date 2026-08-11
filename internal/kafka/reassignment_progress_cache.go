package kafka

import (
	"sync"
	"time"
)

const defaultReassignmentProgressCacheTTL = 2 * time.Second

type reassignmentProgressCacheEntry struct {
	capturedAt time.Time
	expiresAt  time.Time
	replicas   []BrokerLogDirectoryReplica
}

type reassignmentProgressCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]reassignmentProgressCacheEntry
	loads   map[string]*sync.Mutex
}

func newReassignmentProgressCache(ttl time.Duration) *reassignmentProgressCache {
	return &reassignmentProgressCache{ttl: ttl, entries: make(map[string]reassignmentProgressCacheEntry), loads: make(map[string]*sync.Mutex)}
}

func (c *reassignmentProgressCache) lockLoad(clusterID string) func() {
	if c == nil {
		return func() {}
	}
	c.mu.Lock()
	lock := c.loads[clusterID]
	if lock == nil {
		lock = &sync.Mutex{}
		c.loads[clusterID] = lock
	}
	c.mu.Unlock()
	lock.Lock()
	return lock.Unlock
}

func (c *reassignmentProgressCache) get(clusterID string, now time.Time) ([]BrokerLogDirectoryReplica, time.Time, bool) {
	if c == nil {
		return nil, time.Time{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[clusterID]
	if !ok || !now.Before(entry.expiresAt) {
		delete(c.entries, clusterID)
		return nil, time.Time{}, false
	}
	return append([]BrokerLogDirectoryReplica(nil), entry.replicas...), entry.capturedAt, true
}

func (c *reassignmentProgressCache) set(clusterID string, now time.Time, replicas []BrokerLogDirectoryReplica) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[clusterID] = reassignmentProgressCacheEntry{
		capturedAt: now,
		expiresAt:  now.Add(c.ttl),
		replicas:   append([]BrokerLogDirectoryReplica(nil), replicas...),
	}
}
