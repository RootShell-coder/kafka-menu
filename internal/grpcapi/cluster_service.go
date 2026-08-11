package grpcapi

import (
	"context"
	"fmt"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type ClusterService struct {
	store                   ClusterStore
	sessionClusterMutations SessionClusterMutationStore
	selectionAuthorizer     ClusterSelectionAuthorizer
	kafka                   KafkaReader
	defaultCluster          kafka.ClusterConfig
	timeout                 time.Duration
}

type ClusterServiceOptions struct {
	Store                   ClusterStore
	SessionClusterMutations SessionClusterMutationStore
	SelectionAuthorizer     ClusterSelectionAuthorizer
	Kafka                   KafkaReader
	DefaultCluster          kafka.ClusterConfig
	Timeout                 time.Duration
}

func NewClusterService(options ClusterServiceOptions) ClusterService {
	sessionClusterMutations := options.SessionClusterMutations
	if sessionClusterMutations == nil {
		sessionClusterMutations, _ = options.Store.(SessionClusterMutationStore)
	}
	return ClusterService{
		store:                   options.Store,
		sessionClusterMutations: sessionClusterMutations,
		selectionAuthorizer:     options.SelectionAuthorizer,
		kafka:                   options.Kafka,
		defaultCluster:          defaultCluster(options.DefaultCluster, options.Timeout),
		timeout:                 defaultTimeout(options.Timeout),
	}
}

func (s ClusterService) ListClusters(ctx context.Context, request ListClustersRequest) (ListClustersResponse, error) {
	if s.store == nil {
		cluster := clusterFromKafkaConfig(s.defaultCluster)
		return ListClustersResponse{
			Clusters:               []Cluster{cluster},
			Page:                   pageResponse(1),
			SupportedKafkaVersions: kafka.SupportedKafkaVersions(),
		}, nil
	}

	clusters, err := s.store.ListClusters(ctx)
	if err != nil {
		return ListClustersResponse{}, fmt.Errorf("list clusters: %w", err)
	}
	total := len(clusters)
	limit := pageSize(request.Page, len(clusters), 1000)
	if limit < len(clusters) {
		clusters = clusters[:limit]
	}
	response := ListClustersResponse{
		Clusters:               make([]Cluster, 0, len(clusters)),
		Page:                   pageResponse(total),
		SupportedKafkaVersions: kafka.SupportedKafkaVersions(),
	}
	for _, cluster := range clusters {
		row := clusterFromStorage(cluster)
		if snapshots, ok := s.store.(interface {
			GetClusterCapabilitySnapshot(context.Context, string) (storage.ClusterCapabilitySnapshot, error)
		}); ok {
			if snapshot, snapshotErr := snapshots.GetClusterCapabilitySnapshot(ctx, cluster.ID); snapshotErr == nil {
				row.KafkaCompatibilityKnown = true
				row.KafkaCompatible = snapshot.Compatible
				row.KafkaCompatibilityError = snapshot.CompatibilityError
				row.KafkaMixedVersion = snapshot.Mixed
				row.KafkaObservedBrokerCount = int32(snapshot.ObservedBrokerCount)
				row.KafkaCapabilityProbedAt = snapshot.ProbedAt
				row.KafkaCapabilityStale = !snapshot.ExpiresAt.After(time.Now())
				row.KafkaCapabilitySource = snapshot.Source
			}
		}
		response.Clusters = append(response.Clusters, row)
	}
	return response, nil
}

func (s ClusterService) GetCluster(ctx context.Context, request GetClusterRequest) (Cluster, error) {
	cluster, stored, err := s.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return Cluster{}, err
	}
	if stored.ID != "" {
		return clusterFromStorage(stored), nil
	}
	return clusterFromKafkaConfig(cluster), nil
}

func (s ClusterService) TestCluster(ctx context.Context, request TestClusterRequest) (TestClusterResponse, error) {
	if s.kafka == nil {
		return TestClusterResponse{Success: false, Error: "kafka service is not configured"}, nil
	}
	cluster, _, err := s.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return TestClusterResponse{}, err
	}
	info, err := s.kafka.TestConnection(ctx, cluster)
	if err != nil {
		return TestClusterResponse{Success: false, Error: err.Error()}, nil
	}
	return TestClusterResponse{
		Success:  true,
		Overview: overviewFromKafka(cluster, info),
	}, nil
}

func (s ClusterService) SelectCluster(ctx context.Context, request SelectClusterRequest) (Cluster, error) {
	if request.Cluster.ID == "" {
		return Cluster{}, fmt.Errorf("cluster id is required")
	}
	if s.store == nil || s.sessionClusterMutations == nil || s.selectionAuthorizer == nil {
		return Cluster{}, fmt.Errorf("session cluster mutation service is not configured")
	}
	cluster, err := s.store.GetCluster(ctx, request.Cluster.ID)
	if err != nil {
		return Cluster{}, fmt.Errorf("get cluster %s: %w", request.Cluster.ID, err)
	}
	if !cluster.Enabled {
		return Cluster{}, storage.ErrClusterDisabled
	}
	if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
		return Cluster{}, fmt.Errorf("select cluster %s: %w", cluster.ID, err)
	}
	sessionID, event, err := s.selectionAuthorizer.AuthorizeClusterSelection(ctx, cluster)
	if err != nil {
		return Cluster{}, err
	}
	if sessionID == "" {
		return Cluster{}, fmt.Errorf("trusted session id is required")
	}
	// The caller supplies identity and authorization context only. The service
	// owns mutation target and outcome fields to avoid client-controlled audit.
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = "cluster.select"
	event.TargetType = "cluster"
	event.TargetName = cluster.ID
	event.Success = true
	event.ErrorMessage = ""
	if err := s.sessionClusterMutations.SelectSessionClusterWithAudit(ctx, sessionID, cluster.ID, event); err != nil {
		return Cluster{}, fmt.Errorf("select cluster %s: %w", cluster.ID, err)
	}
	return clusterFromStorage(cluster), nil
}

func (s ClusterService) resolveCluster(ctx context.Context, ref ClusterRef) (kafka.ClusterConfig, storage.Cluster, error) {
	if ref.ID == "" || s.store == nil {
		return s.defaultCluster, storage.Cluster{}, nil
	}
	cluster, err := s.store.GetCluster(ctx, ref.ID)
	if err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, fmt.Errorf("get cluster %s: %w", ref.ID, err)
	}
	if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, fmt.Errorf("resolve cluster %s: %w", ref.ID, err)
	}
	return kafkaConfigFromStorage(cluster, s.timeout), cluster, nil
}

func clusterFromKafkaConfig(cluster kafka.ClusterConfig) Cluster {
	return Cluster{
		ID:               cluster.ID,
		Name:             cluster.Name,
		BootstrapServers: stringsJoin(cluster.BootstrapServers),
		KafkaVersion:     cluster.KafkaVersion,
		TLSEnabled:       cluster.TLSEnabled,
		TLSServerName:    cluster.TLSServerName,
		TLSMinVersion:    cluster.TLSMinVersion,
		SASLMechanism:    cluster.SASLMechanism,
		ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefreshMS: cluster.MetadataRefresh.Milliseconds(), MetadataRetryMax: int32(cluster.MetadataRetryMax), MetadataBackoffMS: cluster.MetadataBackoff.Milliseconds(), DialTimeoutMS: cluster.DialTimeout.Milliseconds(), ReadTimeoutMS: cluster.ReadTimeout.Milliseconds(), WriteTimeoutMS: cluster.WriteTimeout.Milliseconds(),
		ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: int32(cluster.ProduceRetryMax), ProduceRetryBackoffMS: cluster.ProduceRetryBackoff.Milliseconds(), ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: int32(cluster.ProduceMaxRecordBytes), ProduceMaxRequestBytes: int32(cluster.ProduceMaxRequestBytes),
		ReadOnly: cluster.ReadOnly,
		Enabled:  true,
	}
}

func defaultCluster(cluster kafka.ClusterConfig, timeout time.Duration) kafka.ClusterConfig {
	if cluster.ID == "" {
		cluster.ID = "local-kafka"
	}
	if cluster.Name == "" {
		cluster.Name = "Local Kafka"
	}
	if cluster.Timeout <= 0 {
		cluster.Timeout = defaultTimeout(timeout)
	}
	return cluster
}

func defaultTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 10 * time.Second
	}
	return timeout
}

func stringsJoin(values []string) string {
	if len(values) == 0 {
		return ""
	}
	result := values[0]
	for _, value := range values[1:] {
		result += "," + value
	}
	return result
}
