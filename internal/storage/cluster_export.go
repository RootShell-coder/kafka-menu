package storage

import (
	"context"
	"fmt"
	"time"
)

type ClusterExport struct {
	ID                     string                   `json:"id"`
	Name                   string                   `json:"name"`
	BootstrapServers       string                   `json:"bootstrap_servers"`
	TLSEnabled             bool                     `json:"tls_enabled"`
	TLSServerName          string                   `json:"tls_server_name,omitempty"`
	TLSMinVersion          string                   `json:"tls_min_version,omitempty"`
	SASLMechanism          string                   `json:"sasl_mechanism,omitempty"`
	KafkaVersion           string                   `json:"kafka_version"`
	ClientID               string                   `json:"client_id,omitempty"`
	RackID                 string                   `json:"rack_id,omitempty"`
	MetadataRefreshMS      int64                    `json:"metadata_refresh_ms,omitempty"`
	MetadataRetryMax       int                      `json:"metadata_retry_max,omitempty"`
	MetadataBackoffMS      int64                    `json:"metadata_backoff_ms,omitempty"`
	DialTimeoutMS          int64                    `json:"dial_timeout_ms,omitempty"`
	ReadTimeoutMS          int64                    `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMS         int64                    `json:"write_timeout_ms,omitempty"`
	ProduceRequiredAcks    string                   `json:"produce_required_acks,omitempty"`
	ProduceIdempotence     string                   `json:"produce_idempotence,omitempty"`
	ProduceRetryMax        int                      `json:"produce_retry_max,omitempty"`
	ProduceRetryBackoffMS  int64                    `json:"produce_retry_backoff_ms,omitempty"`
	ProduceCompression     string                   `json:"produce_compression,omitempty"`
	ProducePartitioner     string                   `json:"produce_partitioner,omitempty"`
	ProduceMaxRecordBytes  int                      `json:"produce_max_record_bytes,omitempty"`
	ProduceMaxRequestBytes int                      `json:"produce_max_request_bytes,omitempty"`
	PlatformEndpoints      []PlatformEndpointExport `json:"platform_endpoints,omitempty"`
	Description            string                   `json:"description,omitempty"`
	ReadOnly               bool                     `json:"readonly"`
	Enabled                bool                     `json:"enabled"`
}

type PlatformEndpointExport struct {
	ID                 string               `json:"id"`
	Kind               PlatformEndpointKind `json:"kind"`
	Name               string               `json:"name"`
	URL                string               `json:"url"`
	Enabled            bool                 `json:"enabled"`
	Default            bool                 `json:"default"`
	RequestTimeoutMS   int64                `json:"request_timeout_ms"`
	RowLimit           int                  `json:"row_limit"`
	ByteLimit          int64                `json:"byte_limit"`
	TaskLogURLTemplate string               `json:"task_log_url_template,omitempty"`
}

func (s *Store) ExportClusterSettings(ctx context.Context) ([]ClusterExport, error) {
	clusters, err := s.ListClusters(ctx)
	if err != nil {
		return nil, err
	}

	exported := make([]ClusterExport, 0, len(clusters))
	for _, cluster := range clusters {
		endpoints, err := s.exportPlatformEndpoints(ctx, cluster.ID)
		if err != nil {
			return nil, err
		}
		exported = append(exported, ClusterExport{
			ID:               cluster.ID,
			Name:             cluster.Name,
			BootstrapServers: cluster.BootstrapServers,
			TLSEnabled:       cluster.TLSEnabled,
			TLSServerName:    cluster.TLSServerName,
			TLSMinVersion:    cluster.TLSMinVersion,
			SASLMechanism:    cluster.SASLMechanism,
			KafkaVersion:     cluster.KafkaVersion,
			ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefreshMS: cluster.MetadataRefresh.Milliseconds(), MetadataRetryMax: cluster.MetadataRetryMax, MetadataBackoffMS: cluster.MetadataBackoff.Milliseconds(), DialTimeoutMS: cluster.DialTimeout.Milliseconds(), ReadTimeoutMS: cluster.ReadTimeout.Milliseconds(), WriteTimeoutMS: cluster.WriteTimeout.Milliseconds(),
			ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: cluster.ProduceRetryMax, ProduceRetryBackoffMS: cluster.ProduceRetryBackoff.Milliseconds(), ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: cluster.ProduceMaxRecordBytes, ProduceMaxRequestBytes: cluster.ProduceMaxRequestBytes,
			PlatformEndpoints: endpoints,
			Description:       cluster.Description,
			ReadOnly:          cluster.ReadOnly,
			Enabled:           cluster.Enabled,
		})
	}
	return exported, nil
}

func (s *Store) ImportClusterSettings(ctx context.Context, clusters []ClusterExport) error {
	return importClusterSettings(ctx, s.db, clusters)
}

func importClusterSettings(ctx context.Context, exec sqlExecutor, clusters []ClusterExport) error {
	for _, cluster := range clusters {
		if cluster.ID == "" {
			return fmt.Errorf("cluster export item id is required")
		}
		if err := upsertCluster(ctx, exec, Cluster{
			ID:               cluster.ID,
			Name:             cluster.Name,
			BootstrapServers: cluster.BootstrapServers,
			TLSEnabled:       cluster.TLSEnabled,
			TLSServerName:    cluster.TLSServerName,
			TLSMinVersion:    cluster.TLSMinVersion,
			SASLMechanism:    cluster.SASLMechanism,
			KafkaVersion:     cluster.KafkaVersion,
			ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefresh: time.Duration(cluster.MetadataRefreshMS) * time.Millisecond, MetadataRetryMax: cluster.MetadataRetryMax, MetadataBackoff: time.Duration(cluster.MetadataBackoffMS) * time.Millisecond, DialTimeout: time.Duration(cluster.DialTimeoutMS) * time.Millisecond, ReadTimeout: time.Duration(cluster.ReadTimeoutMS) * time.Millisecond, WriteTimeout: time.Duration(cluster.WriteTimeoutMS) * time.Millisecond,
			ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: cluster.ProduceRetryMax, ProduceRetryBackoff: time.Duration(cluster.ProduceRetryBackoffMS) * time.Millisecond, ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: cluster.ProduceMaxRecordBytes, ProduceMaxRequestBytes: cluster.ProduceMaxRequestBytes,
			Description: cluster.Description,
			ReadOnly:    cluster.ReadOnly,
			Enabled:     cluster.Enabled,
		}); err != nil {
			return err
		}
		for _, endpoint := range cluster.PlatformEndpoints {
			if err := upsertPlatformEndpoint(ctx, exec, PlatformEndpoint{
				ID: endpoint.ID, ClusterID: cluster.ID, Kind: endpoint.Kind, Name: endpoint.Name, URL: endpoint.URL,
				Enabled: endpoint.Enabled, Default: endpoint.Default,
				RequestTimeout: time.Duration(endpoint.RequestTimeoutMS) * time.Millisecond,
				RowLimit:       endpoint.RowLimit, ByteLimit: endpoint.ByteLimit, TaskLogURLTemplate: endpoint.TaskLogURLTemplate, HealthStatus: "unknown",
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) exportPlatformEndpoints(ctx context.Context, clusterID string) ([]PlatformEndpointExport, error) {
	result := make([]PlatformEndpointExport, 0)
	for _, kind := range []PlatformEndpointKind{PlatformSchemaRegistry, PlatformKSQLDB, PlatformKafkaConnect} {
		endpoints, err := s.ListPlatformEndpoints(ctx, clusterID, kind)
		if err != nil {
			return nil, err
		}
		for _, endpoint := range endpoints {
			result = append(result, PlatformEndpointExport{
				ID: endpoint.ID, Kind: endpoint.Kind, Name: endpoint.Name, URL: SanitizePlatformURL(endpoint.URL),
				Enabled: endpoint.Enabled, Default: endpoint.Default,
				RequestTimeoutMS: endpoint.RequestTimeout.Milliseconds(), RowLimit: endpoint.RowLimit, ByteLimit: endpoint.ByteLimit,
				TaskLogURLTemplate: endpoint.TaskLogURLTemplate,
			})
		}
	}
	return result, nil
}
