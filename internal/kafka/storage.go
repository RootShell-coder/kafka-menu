package kafka

import (
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func ConfigFromStoredCluster(cluster storage.Cluster, timeout time.Duration) ClusterConfig {
	return ClusterConfig{
		ID:                     cluster.ID,
		Name:                   cluster.Name,
		BootstrapServers:       SplitBootstrapServers(cluster.BootstrapServers),
		TLSEnabled:             cluster.TLSEnabled,
		TLSServerName:          cluster.TLSServerName,
		TLSMinVersion:          cluster.TLSMinVersion,
		SASLMechanism:          cluster.SASLMechanism,
		KafkaVersion:           cluster.KafkaVersion,
		ClientID:               cluster.ClientID,
		RackID:                 cluster.RackID,
		MetadataRefresh:        cluster.MetadataRefresh,
		MetadataRetryMax:       cluster.MetadataRetryMax,
		MetadataBackoff:        cluster.MetadataBackoff,
		DialTimeout:            cluster.DialTimeout,
		ReadTimeout:            cluster.ReadTimeout,
		WriteTimeout:           cluster.WriteTimeout,
		ProduceRequiredAcks:    cluster.ProduceRequiredAcks,
		ProduceIdempotence:     cluster.ProduceIdempotence,
		ProduceRetryMax:        cluster.ProduceRetryMax,
		ProduceRetryBackoff:    cluster.ProduceRetryBackoff,
		ProduceCompression:     cluster.ProduceCompression,
		ProducePartitioner:     cluster.ProducePartitioner,
		ProduceMaxRecordBytes:  cluster.ProduceMaxRecordBytes,
		ProduceMaxRequestBytes: cluster.ProduceMaxRequestBytes,
		SecretRef:              cluster.SecretRef,
		ReadOnly:               cluster.ReadOnly,
		Timeout:                timeout,
	}
}

func ConfigFromStoredClusterChecked(cluster storage.Cluster, timeout time.Duration) (ClusterConfig, error) {
	if _, err := ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
		return ClusterConfig{}, err
	}
	return ConfigFromStoredCluster(cluster, timeout), nil
}
