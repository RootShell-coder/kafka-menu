package brokermonitor

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const (
	defaultRefreshInterval = 30 * time.Second
	defaultProbeTimeout    = 6 * time.Second
	defaultStorageTimeout  = 2 * time.Second
)

type Store interface {
	ListClusters(context.Context) ([]storage.Cluster, error)
	GetBrokerTopology(context.Context, string) ([]storage.BrokerTopologyEntry, error)
	UpdateBrokerProbe(context.Context, string, storage.BrokerTopologyEntry) error
	UpdateBrokerMetrics(context.Context, string, storage.BrokerTopologyEntry) error
}

type Prober interface {
	ProbeBrokers(context.Context, kafka.ClusterConfig, []kafka.Broker) []kafka.Broker
	ListBrokerReplicaMetrics(context.Context, kafka.ClusterConfig, []int32) ([]kafka.BrokerReplicaMetrics, error)
}

type Options struct {
	Store           Store
	Kafka           Prober
	Logger          *slog.Logger
	RefreshInterval time.Duration
	ProbeTimeout    time.Duration
	StorageTimeout  time.Duration
}

type Monitor struct {
	store           Store
	kafka           Prober
	logger          *slog.Logger
	refreshInterval time.Duration
	probeTimeout    time.Duration
	storageTimeout  time.Duration
	trigger         chan string
	triggerMu       sync.Mutex
	pendingTriggers map[string]struct{}
}

func New(options Options) *Monitor {
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Monitor{
		store:           options.Store,
		kafka:           options.Kafka,
		logger:          logger,
		refreshInterval: durationOrDefault(options.RefreshInterval, defaultRefreshInterval),
		probeTimeout:    durationOrDefault(options.ProbeTimeout, defaultProbeTimeout),
		storageTimeout:  durationOrDefault(options.StorageTimeout, defaultStorageTimeout),
		trigger:         make(chan string, 64),
		pendingTriggers: make(map[string]struct{}),
	}
}

func (m *Monitor) Trigger(clusterID string) {
	if m == nil || clusterID == "" {
		return
	}
	m.triggerMu.Lock()
	if _, pending := m.pendingTriggers[clusterID]; pending {
		m.triggerMu.Unlock()
		return
	}
	m.pendingTriggers[clusterID] = struct{}{}
	select {
	case m.trigger <- clusterID:
		m.triggerMu.Unlock()
	default:
		delete(m.pendingTriggers, clusterID)
		m.triggerMu.Unlock()
		m.logger.Warn("broker monitor trigger queue is full", "cluster_id", clusterID)
	}
}

func (m *Monitor) Run(ctx context.Context) {
	if m == nil || m.store == nil || m.kafka == nil {
		return
	}
	m.refresh(ctx, "")
	timer := time.NewTimer(m.refreshInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			m.refresh(ctx, "")
			timer.Reset(m.refreshInterval)
		case clusterID := <-m.trigger:
			m.refresh(ctx, clusterID)
			m.triggerMu.Lock()
			delete(m.pendingTriggers, clusterID)
			m.triggerMu.Unlock()
			resetTimer(timer, m.refreshInterval)
		}
	}
}

func (m *Monitor) refresh(parent context.Context, requestedClusterID string) {
	ctx, cancel := context.WithTimeout(parent, m.storageTimeout)
	clusters, err := m.store.ListClusters(ctx)
	cancel()
	if err != nil {
		m.logger.Warn("list clusters for broker monitoring failed", "error", err)
		return
	}
	var wg sync.WaitGroup
	for _, cluster := range clusters {
		if !cluster.Enabled || requestedClusterID != "" && cluster.ID != requestedClusterID {
			continue
		}
		cluster := cluster
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.refreshCluster(parent, cluster)
		}()
	}
	wg.Wait()
}

func (m *Monitor) refreshCluster(parent context.Context, cluster storage.Cluster) {
	ctx, cancel := context.WithTimeout(parent, m.storageTimeout)
	brokers, err := m.store.GetBrokerTopology(ctx, cluster.ID)
	cancel()
	if err != nil {
		m.logger.Warn("load broker topology for monitoring failed", "cluster_id", cluster.ID, "error", err)
		return
	}
	config := kafka.ConfigFromStoredCluster(cluster, m.probeTimeout)
	m.probeAndStoreCapabilities(parent, config)
	online := make(chan int32, len(brokers))
	var wg sync.WaitGroup
	for _, stored := range brokers {
		stored := stored
		wg.Add(1)
		go func() {
			defer wg.Done()
			if m.probeAndStore(parent, config, stored) {
				online <- stored.BrokerID
			}
		}()
	}
	wg.Wait()
	close(online)
	brokerIDs := make([]int32, 0, len(online))
	for brokerID := range online {
		brokerIDs = append(brokerIDs, brokerID)
	}
	if len(brokerIDs) > 0 {
		m.loadAndStoreMetrics(parent, config, brokerIDs)
		m.loadAndStoreLeadership(parent, config, brokerIDs)
	}
}

func (m *Monitor) loadAndStoreLeadership(parent context.Context, cluster kafka.ClusterConfig, brokerIDs []int32) {
	reader, supported := m.kafka.(interface {
		ListBrokerLeadershipMetrics(context.Context, kafka.ClusterConfig, []int32) ([]kafka.BrokerLeadershipMetrics, error)
	})
	store, writable := m.store.(interface {
		UpdateBrokerLeadership(context.Context, string, storage.BrokerTopologyEntry) error
	})
	if !supported || !writable {
		return
	}
	readCtx, cancelRead := context.WithTimeout(parent, m.probeTimeout)
	metrics, err := reader.ListBrokerLeadershipMetrics(readCtx, cluster, brokerIDs)
	cancelRead()
	if err != nil {
		m.logger.Warn("load broker leadership metrics failed", "cluster_id", cluster.ID, "error", err)
		return
	}
	checkedAt := time.Now().UTC()
	for _, item := range metrics {
		entry := storage.BrokerTopologyEntry{BrokerID: item.BrokerID, LeadershipAvailable: true, LeaderCount: item.LeaderCount, PreferredLeaderCount: item.PreferredLeaderCount, LeadershipCheckedAt: &checkedAt}
		writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
		err := store.UpdateBrokerLeadership(writeCtx, cluster.ID, entry)
		cancelWrite()
		if err != nil {
			m.logger.Warn("store broker leadership metrics failed", "cluster_id", cluster.ID, "broker_id", item.BrokerID, "error", err)
		}
	}
}

func (m *Monitor) probeAndStoreCapabilities(parent context.Context, cluster kafka.ClusterConfig) {
	prober, ok := m.kafka.(interface {
		ProbeClusterCompatibility(context.Context, kafka.ClusterConfig) (kafka.ClusterCompatibilitySnapshot, error)
	})
	writer, okStore := m.store.(interface {
		PutClusterCapabilitySnapshot(context.Context, storage.ClusterCapabilitySnapshot) error
	})
	if !ok || !okStore {
		return
	}
	probeCtx, cancel := context.WithTimeout(parent, m.probeTimeout)
	snapshot, err := prober.ProbeClusterCompatibility(probeCtx, cluster)
	cancel()
	if err != nil {
		m.markStoredCapabilitySnapshotStale(parent, cluster.ID, "stored-probe-failure")
		m.logger.Warn("probe cluster compatibility failed; previous snapshot retained as stale", "cluster_id", cluster.ID, "error", err)
		return
	}
	if snapshot.SuccessfulBrokerCount < snapshot.ObservedBrokerCount {
		if m.markStoredCapabilitySnapshotStale(parent, cluster.ID, "stored-partial-probe-failure") {
			return
		}
	}
	profiles, errProfiles := json.Marshal(snapshot.Profiles)
	common, errCommon := json.Marshal(snapshot.CommonAPIs)
	if errProfiles != nil || errCommon != nil {
		return
	}
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
	err = writer.PutClusterCapabilitySnapshot(writeCtx, storage.ClusterCapabilitySnapshot{ClusterID: cluster.ID, ConfiguredKafkaVersion: cluster.KafkaVersion,
		Compatible: snapshot.Compatible, CompatibilityError: snapshot.CompatibilityError, Mixed: snapshot.Mixed,
		ObservedBrokerCount: snapshot.ObservedBrokerCount, SuccessfulBrokerCount: snapshot.SuccessfulBrokerCount,
		ProfilesJSON: profiles, CommonAPIsJSON: common, ProbedAt: snapshot.ProbedAt, ExpiresAt: snapshot.ExpiresAt, Source: snapshot.Source})
	cancelWrite()
	if err != nil {
		m.logger.Warn("store cluster compatibility snapshot failed", "cluster_id", cluster.ID, "error", err)
	}
}

func (m *Monitor) markStoredCapabilitySnapshotStale(parent context.Context, clusterID, source string) bool {
	staleStore, supported := m.store.(interface {
		GetClusterCapabilitySnapshot(context.Context, string) (storage.ClusterCapabilitySnapshot, error)
		MarkClusterCapabilitySnapshotStale(context.Context, string, string) error
	})
	if !supported {
		return false
	}
	readCtx, cancelRead := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
	_, err := staleStore.GetClusterCapabilitySnapshot(readCtx, clusterID)
	cancelRead()
	if err != nil {
		return false
	}
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
	err = staleStore.MarkClusterCapabilitySnapshotStale(writeCtx, clusterID, source)
	cancelWrite()
	return err == nil
}

func (m *Monitor) probeAndStore(parent context.Context, cluster kafka.ClusterConfig, stored storage.BrokerTopologyEntry) bool {
	probeCtx, cancelProbe := context.WithTimeout(parent, m.probeTimeout)
	result := m.kafka.ProbeBrokers(probeCtx, cluster, []kafka.Broker{{
		ID: stored.BrokerID, Addr: stored.Address, Host: stored.Host, Port: stored.Port, Rack: stored.Rack, Controller: stored.Controller,
	}})
	cancelProbe()
	if len(result) != 1 {
		return false
	}

	entry := probeEntry(result[0])
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
	err := m.store.UpdateBrokerProbe(writeCtx, cluster.ID, entry)
	cancelWrite()
	if err != nil {
		m.logger.Warn("store broker probe failed", "cluster_id", cluster.ID, "broker_id", stored.BrokerID, "error", err)
	}
	return result[0].Connected
}

func (m *Monitor) loadAndStoreMetrics(parent context.Context, cluster kafka.ClusterConfig, brokerIDs []int32) {
	metricsCtx, cancelMetrics := context.WithTimeout(parent, m.probeTimeout)
	metrics, err := m.kafka.ListBrokerReplicaMetrics(metricsCtx, cluster, brokerIDs)
	cancelMetrics()
	if err != nil {
		m.logger.Warn("load broker replica metrics failed", "cluster_id", cluster.ID, "error", err)
		return
	}
	checkedAt := time.Now().UTC()
	for _, item := range metrics {
		entry := metricsEntry(item, checkedAt)
		writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(parent), m.storageTimeout)
		err := m.store.UpdateBrokerMetrics(writeCtx, cluster.ID, entry)
		cancelWrite()
		if err != nil {
			m.logger.Warn("store broker metrics failed", "cluster_id", cluster.ID, "broker_id", item.BrokerID, "error", err)
		}
	}
}

func probeEntry(broker kafka.Broker) storage.BrokerTopologyEntry {
	var checkedAt *time.Time
	if !broker.CheckedAt.IsZero() {
		value := broker.CheckedAt.UTC()
		checkedAt = &value
	}
	return storage.BrokerTopologyEntry{
		BrokerID:            broker.ID,
		StatusKnown:         !broker.StatusStale,
		Connected:           broker.Connected,
		LatencyAvailable:    broker.LatencyAvailable,
		LatencyMilliseconds: broker.Latency.Milliseconds(),
		ConnectionError:     broker.ConnectionError,
		CheckedAt:           checkedAt,
	}
}

func metricsEntry(metrics kafka.BrokerReplicaMetrics, checkedAt time.Time) storage.BrokerTopologyEntry {
	checkedAt = checkedAt.UTC()
	return storage.BrokerTopologyEntry{
		BrokerID:            metrics.BrokerID,
		MetricsAvailable:    true,
		LogDirectoryCount:   metrics.LogDirectoryCount,
		ReplicaCount:        metrics.ReplicaCount,
		LaggingReplicaCount: metrics.LaggingReplicaCount,
		FutureReplicaCount:  metrics.FutureReplicaCount,
		TotalOffsetLag:      metrics.TotalOffsetLag,
		MaxOffsetLag:        metrics.MaxOffsetLag,
		ReplicaSizeBytes:    metrics.ReplicaSizeBytes,
		TotalBytes:          metrics.TotalBytes,
		UsableBytes:         metrics.UsableBytes,
		MetricsCheckedAt:    &checkedAt,
	}
}

func durationOrDefault(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

func resetTimer(timer *time.Timer, duration time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(duration)
}
