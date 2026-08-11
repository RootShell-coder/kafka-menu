package kafka

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const defaultFeatureCacheTTL = 30 * time.Second

type featureCacheEntry struct {
	snapshot  ClusterFeatureSnapshot
	expiresAt time.Time
}

type clusterFeatureCache struct {
	mu      sync.RWMutex
	ttl     time.Duration
	entries map[string]featureCacheEntry
}

func newClusterFeatureCache(ttl time.Duration) *clusterFeatureCache {
	if ttl <= 0 {
		ttl = defaultFeatureCacheTTL
	}
	return &clusterFeatureCache{ttl: ttl, entries: make(map[string]featureCacheEntry)}
}

func (c *clusterFeatureCache) get(key string, now time.Time) (ClusterFeatureSnapshot, bool) {
	if c == nil || key == "" {
		return ClusterFeatureSnapshot{}, false
	}
	c.mu.RLock()
	entry, ok := c.entries[key]
	c.mu.RUnlock()
	if !ok || !now.Before(entry.expiresAt) {
		return ClusterFeatureSnapshot{}, false
	}
	return entry.snapshot, true
}

func (c *clusterFeatureCache) set(key string, snapshot ClusterFeatureSnapshot, now time.Time) {
	if c == nil || key == "" {
		return
	}
	c.mu.Lock()
	c.entries[key] = featureCacheEntry{snapshot: snapshot, expiresAt: now.Add(c.ttl)}
	c.mu.Unlock()
}

func (c *clusterFeatureCache) invalidateCluster(clusterID string) {
	if c == nil {
		return
	}
	prefix := strings.TrimSpace(clusterID) + "\x00"
	c.mu.Lock()
	for key := range c.entries {
		if clusterID == "" || strings.HasPrefix(key, prefix) {
			delete(c.entries, key)
		}
	}
	c.mu.Unlock()
}

func featureCacheKey(cfg ClusterConfig) string {
	return strings.Join([]string{
		strings.TrimSpace(cfg.ID),
		strings.Join(cfg.BootstrapServers, ","),
		strings.TrimSpace(cfg.KafkaVersion),
		strings.TrimSpace(cfg.SASLMechanism),
		strings.TrimSpace(cfg.SecretRef),
		strings.TrimSpace(cfg.TLSServerName),
		strings.TrimSpace(cfg.TLSMinVersion),
		strings.TrimSpace(cfg.ClientID),
		strings.TrimSpace(cfg.RackID),
		cfg.MetadataRefresh.String(),
		fmt.Sprintf("%d", cfg.MetadataRetryMax),
		cfg.MetadataBackoff.String(),
		cfg.DialTimeout.String(),
		cfg.ReadTimeout.String(),
		cfg.WriteTimeout.String(),
		strings.TrimSpace(cfg.TLSCARef),
		strings.TrimSpace(cfg.TLSClientCertRef),
		strings.TrimSpace(cfg.TLSClientKeyRef),
	}, "\x00")
}

func (s Service) requireFeature(ctx context.Context, cfg ClusterConfig, feature FeatureName, operation string, target OperationTarget) error {
	snapshot, err := s.GetClusterFeatureSnapshot(ctx, cfg)
	if err != nil {
		return &OperationError{Code: ErrorCodeBrokerUnavailable, Operation: operation, Target: target, Retriable: true, Err: err}
	}
	return snapshot.Require(feature, operation, target)
}
