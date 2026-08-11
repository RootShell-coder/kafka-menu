package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type initialClusterStore interface {
	SeedInitialCluster(context.Context, storage.Cluster, []storage.PlatformEndpoint) (bool, error)
}

func seedInitialCluster(ctx context.Context, store initialClusterStore, cfg serverConfig) error {
	if store == nil {
		return nil
	}
	cluster := storage.Cluster{
		ID:               cfg.KafkaCluster.ID,
		Name:             cfg.KafkaCluster.Name,
		BootstrapServers: strings.Join(cfg.KafkaCluster.BootstrapServers, ","),
		TLSEnabled:       cfg.KafkaCluster.TLSEnabled,
		TLSServerName:    cfg.KafkaCluster.TLSServerName,
		TLSMinVersion:    cfg.KafkaCluster.TLSMinVersion,
		ClientID:         cfg.KafkaCluster.ClientID, RackID: cfg.KafkaCluster.RackID, MetadataRefresh: cfg.KafkaCluster.MetadataRefresh, MetadataRetryMax: cfg.KafkaCluster.MetadataRetryMax, MetadataBackoff: cfg.KafkaCluster.MetadataBackoff, DialTimeout: cfg.KafkaCluster.DialTimeout, ReadTimeout: cfg.KafkaCluster.ReadTimeout, WriteTimeout: cfg.KafkaCluster.WriteTimeout,
		ProduceRequiredAcks: cfg.KafkaCluster.ProduceRequiredAcks, ProduceIdempotence: cfg.KafkaCluster.ProduceIdempotence, ProduceRetryMax: cfg.KafkaCluster.ProduceRetryMax, ProduceRetryBackoff: cfg.KafkaCluster.ProduceRetryBackoff, ProduceCompression: cfg.KafkaCluster.ProduceCompression, ProducePartitioner: cfg.KafkaCluster.ProducePartitioner, ProduceMaxRecordBytes: cfg.KafkaCluster.ProduceMaxRecordBytes, ProduceMaxRequestBytes: cfg.KafkaCluster.ProduceMaxRequestBytes,
		SASLMechanism: cfg.KafkaCluster.SASLMechanism,
		KafkaVersion:  cfg.KafkaCluster.KafkaVersion,
		SecretRef:     cfg.KafkaCluster.SecretRef,
		ReadOnly:      cfg.KafkaCluster.ReadOnly,
		Enabled:       true,
	}
	if _, err := store.SeedInitialCluster(ctx, cluster, initialPlatformEndpoints(cluster.ID, cfg)); err != nil {
		return fmt.Errorf("seed initial Kafka cluster: %w", err)
	}
	return nil
}

func initialPlatformEndpoints(clusterID string, cfg serverConfig) []storage.PlatformEndpoint {
	configured := []struct {
		kind storage.PlatformEndpointKind
		url  string
	}{
		{storage.PlatformSchemaRegistry, cfg.SchemaURL},
		{storage.PlatformKSQLDB, cfg.KSQLDBURL},
		{storage.PlatformKafkaConnect, cfg.KafkaConnectURL},
	}
	endpoints := make([]storage.PlatformEndpoint, 0, len(configured))
	for _, item := range configured {
		if strings.TrimSpace(item.url) == "" {
			continue
		}
		endpoints = append(endpoints, storage.PlatformEndpoint{
			ID: clusterID + ":" + string(item.kind) + ":default", ClusterID: clusterID,
			Kind: item.kind, Name: "Default", URL: strings.TrimSpace(item.url), Enabled: true, Default: true,
			RequestTimeout: 10 * time.Second, RowLimit: 500, ByteLimit: 32 << 20, HealthStatus: "unknown",
		})
	}
	return endpoints
}
