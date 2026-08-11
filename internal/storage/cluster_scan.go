package storage

import "time"

type clusterScanner interface {
	Scan(dest ...any) error
}

func scanCluster(scanner clusterScanner) (Cluster, error) {
	var cluster Cluster
	var tlsEnabled, readOnly, enabled any
	var createdAt, updatedAt any
	var metadataRefreshMS, metadataBackoffMS, dialTimeoutMS, readTimeoutMS, writeTimeoutMS, produceRetryBackoffMS int64

	if err := scanner.Scan(
		&cluster.ID,
		&cluster.Name,
		&cluster.BootstrapServers,
		&tlsEnabled,
		&cluster.TLSServerName,
		&cluster.TLSMinVersion,
		&cluster.SASLMechanism,
		&cluster.KafkaVersion,
		&cluster.ClientID,
		&cluster.RackID,
		&metadataRefreshMS,
		&cluster.MetadataRetryMax,
		&metadataBackoffMS,
		&dialTimeoutMS,
		&readTimeoutMS,
		&writeTimeoutMS,
		&cluster.ProduceRequiredAcks,
		&cluster.ProduceIdempotence,
		&cluster.ProduceRetryMax,
		&produceRetryBackoffMS,
		&cluster.ProduceCompression,
		&cluster.ProducePartitioner,
		&cluster.ProduceMaxRecordBytes,
		&cluster.ProduceMaxRequestBytes,
		&cluster.SecretRef,
		&cluster.Description,
		&readOnly,
		&enabled,
		&createdAt,
		&updatedAt,
	); err != nil {
		return Cluster{}, err
	}

	cluster.TLSEnabled = dbBool(tlsEnabled)
	cluster.MetadataRefresh = time.Duration(metadataRefreshMS) * time.Millisecond
	cluster.MetadataBackoff = time.Duration(metadataBackoffMS) * time.Millisecond
	cluster.DialTimeout = time.Duration(dialTimeoutMS) * time.Millisecond
	cluster.ReadTimeout = time.Duration(readTimeoutMS) * time.Millisecond
	cluster.WriteTimeout = time.Duration(writeTimeoutMS) * time.Millisecond
	cluster.ProduceRetryBackoff = time.Duration(produceRetryBackoffMS) * time.Millisecond
	cluster.ReadOnly = dbBool(readOnly)
	cluster.Enabled = dbBool(enabled)
	cluster.CreatedAt = parseDBTime(createdAt)
	cluster.UpdatedAt = parseDBTime(updatedAt)
	return cluster, nil
}
