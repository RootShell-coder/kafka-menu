package brokermonitor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeStore struct {
	mu         sync.Mutex
	updates    []storage.BrokerTopologyEntry
	metrics    []storage.BrokerTopologyEntry
	capability *storage.ClusterCapabilitySnapshot
}

func (f *fakeStore) PutClusterCapabilitySnapshot(_ context.Context, snapshot storage.ClusterCapabilitySnapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.capability = &snapshot
	return nil
}

func (f *fakeStore) GetClusterCapabilitySnapshot(context.Context, string) (storage.ClusterCapabilitySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.capability == nil {
		return storage.ClusterCapabilitySnapshot{}, storage.ErrNotFound
	}
	return *f.capability, nil
}

func (f *fakeStore) MarkClusterCapabilitySnapshotStale(_ context.Context, _ string, source string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.capability != nil {
		f.capability.ExpiresAt = time.Now().Add(-time.Second)
		f.capability.Source = source
	}
	return nil
}

func (f *fakeStore) ListClusters(context.Context) ([]storage.Cluster, error) {
	return []storage.Cluster{{ID: "local", Name: "Local", BootstrapServers: "kafka-1:9092", KafkaVersion: "3.9.0", Enabled: true}}, nil
}

func (f *fakeStore) GetBrokerTopology(context.Context, string) ([]storage.BrokerTopologyEntry, error) {
	return []storage.BrokerTopologyEntry{{BrokerID: 1, Address: "kafka-1:9092"}, {BrokerID: 2, Address: "kafka-2:9092"}}, nil
}

func (f *fakeStore) UpdateBrokerProbe(_ context.Context, _ string, entry storage.BrokerTopologyEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates = append(f.updates, entry)
	return nil
}

func (f *fakeStore) UpdateBrokerMetrics(_ context.Context, _ string, entry storage.BrokerTopologyEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.metrics = append(f.metrics, entry)
	return nil
}

type fakeProber struct{}

type failingCompatibilityProber struct{ fakeProber }

func (failingCompatibilityProber) ProbeClusterCompatibility(context.Context, kafka.ClusterConfig) (kafka.ClusterCompatibilitySnapshot, error) {
	return kafka.ClusterCompatibilitySnapshot{}, errors.New("probe unavailable")
}

func (fakeProber) ProbeClusterCompatibility(context.Context, kafka.ClusterConfig) (kafka.ClusterCompatibilitySnapshot, error) {
	now := time.Now().UTC()
	return kafka.ClusterCompatibilitySnapshot{ConfiguredKafkaVersion: "3.9.0", Compatible: true, ObservedBrokerCount: 2,
		SuccessfulBrokerCount: 2, ProbedAt: now, ExpiresAt: now.Add(time.Minute), Source: "live"}, nil
}

func (fakeProber) ProbeBrokers(ctx context.Context, _ kafka.ClusterConfig, brokers []kafka.Broker) []kafka.Broker {
	broker := brokers[0]
	broker.CheckedAt = time.Now().UTC()
	broker.StatusStale = false
	broker.Connected = broker.ID == 2
	if broker.Connected {
		broker.LatencyAvailable = true
		broker.Latency = 7 * time.Millisecond
	} else {
		<-ctx.Done()
		broker.ConnectionError = "probe timeout"
	}
	return []kafka.Broker{broker}
}

func (fakeProber) ListBrokerReplicaMetrics(_ context.Context, _ kafka.ClusterConfig, brokerIDs []int32) ([]kafka.BrokerReplicaMetrics, error) {
	metrics := make([]kafka.BrokerReplicaMetrics, 0, len(brokerIDs))
	for _, brokerID := range brokerIDs {
		metrics = append(metrics, kafka.BrokerReplicaMetrics{BrokerID: brokerID, ReplicaCount: 4, ReplicaSizeBytes: 1024, TotalBytes: 4096, UsableBytes: 2048})
	}
	return metrics, nil
}

func TestRefreshStoresEveryNodeWithIndependentWriteContext(t *testing.T) {
	store := &fakeStore{}
	monitor := New(Options{Store: store, Kafka: fakeProber{}, ProbeTimeout: 10 * time.Millisecond, StorageTimeout: time.Second})
	monitor.refresh(context.Background(), "")

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.updates) != 2 {
		t.Fatalf("updates = %d, want 2", len(store.updates))
	}
	states := map[int32]bool{}
	for _, update := range store.updates {
		states[update.BrokerID] = update.Connected
	}
	if states[1] || !states[2] {
		t.Fatalf("unexpected node states: %#v", states)
	}
	if len(store.metrics) != 1 || store.metrics[0].BrokerID != 2 || store.metrics[0].ReplicaCount != 4 || !store.metrics[0].MetricsAvailable {
		t.Fatalf("unexpected metrics updates: %#v", store.metrics)
	}
	if store.capability == nil || !store.capability.Compatible || store.capability.ObservedBrokerCount != 2 {
		t.Fatalf("capability snapshot was not persisted: %#v", store.capability)
	}
}

func TestCompatibilityProbeFailureRetainsAndMarksStoredSnapshotStale(t *testing.T) {
	now := time.Now().UTC()
	store := &fakeStore{capability: &storage.ClusterCapabilitySnapshot{ClusterID: "local", Compatible: true, ExpiresAt: now.Add(time.Minute), Source: "live"}}
	monitor := New(Options{Store: store, Kafka: failingCompatibilityProber{}, ProbeTimeout: time.Second, StorageTimeout: time.Second})
	monitor.probeAndStoreCapabilities(context.Background(), kafka.ClusterConfig{ID: "local", KafkaVersion: "3.9.0"})
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.capability == nil || !store.capability.Compatible || store.capability.Source != "stored-probe-failure" || !store.capability.ExpiresAt.Before(time.Now()) {
		t.Fatalf("stored snapshot was not retained as stale: %#v", store.capability)
	}
}

func TestDefaultRefreshPolicy(t *testing.T) {
	monitor := New(Options{})
	if monitor.refreshInterval != 30*time.Second {
		t.Fatalf("refresh interval = %s, want 30s", monitor.refreshInterval)
	}
	if monitor.probeTimeout != 6*time.Second {
		t.Fatalf("probe timeout = %s, want 6s", monitor.probeTimeout)
	}
}

func TestTriggerDeduplicatesClusterWhileRefreshIsPending(t *testing.T) {
	monitor := New(Options{})
	monitor.Trigger("local")
	monitor.Trigger("local")
	if queued := len(monitor.trigger); queued != 1 {
		t.Fatalf("queued triggers = %d, want 1", queued)
	}
}
