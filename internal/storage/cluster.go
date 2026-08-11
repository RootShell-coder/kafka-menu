package storage

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type Cluster struct {
	ID                     string
	Name                   string
	BootstrapServers       string
	TLSEnabled             bool
	TLSServerName          string
	TLSMinVersion          string
	SASLMechanism          string
	KafkaVersion           string
	ClientID               string
	RackID                 string
	MetadataRefresh        time.Duration
	MetadataRetryMax       int
	MetadataBackoff        time.Duration
	DialTimeout            time.Duration
	ReadTimeout            time.Duration
	WriteTimeout           time.Duration
	ProduceRequiredAcks    string
	ProduceIdempotence     string
	ProduceRetryMax        int
	ProduceRetryBackoff    time.Duration
	ProduceCompression     string
	ProducePartitioner     string
	ProduceMaxRecordBytes  int
	ProduceMaxRequestBytes int
	SecretRef              string
	Description            string
	ReadOnly               bool
	Enabled                bool
	CreatedAt              time.Time
	UpdatedAt              time.Time
}

type sqlExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type sqlQueryExecutor interface {
	sqlExecutor
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) UpsertCluster(ctx context.Context, cluster Cluster) error {
	return upsertCluster(ctx, s.db, cluster)
}

const initialClusterSeedSetting = "bootstrap.initial_cluster_seeded"

func (s *Store) SeedInitialCluster(ctx context.Context, cluster Cluster, endpoints []PlatformEndpoint) (bool, error) {
	if err := validateCluster(cluster); err != nil {
		return false, err
	}
	now := dbTimeNow()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin initial cluster seed: %w", err)
	}
	defer tx.Rollback()

	marker, err := tx.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO app_settings(key, value, updated_at)
VALUES (%s)
ON CONFLICT(key) DO NOTHING
`, placeholders(3)), initialClusterSeedSetting, "true", now)
	if err != nil {
		return false, fmt.Errorf("write initial cluster seed marker: %w", err)
	}
	markerRows, err := marker.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read initial cluster seed marker result: %w", err)
	}
	if markerRows == 0 {
		return false, nil
	}

	inserted, err := insertClusterIfMissing(ctx, tx, cluster, now)
	if err != nil {
		return false, err
	}
	if inserted {
		for _, endpoint := range endpoints {
			if endpoint.ClusterID != cluster.ID {
				return false, fmt.Errorf("initial platform endpoint %s belongs to another cluster", endpoint.ID)
			}
			if err := upsertPlatformEndpoint(ctx, tx, endpoint); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit initial cluster seed: %w", err)
	}
	return inserted, nil
}

func insertClusterIfMissing(ctx context.Context, exec sqlExecutor, cluster Cluster, now string) (bool, error) {
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO clusters (
    id, name, bootstrap_servers, tls_enabled, tls_server_name, tls_min_version, sasl_mechanism, kafka_version,
    client_id, rack_id, metadata_refresh_ms, metadata_retry_max, metadata_backoff_ms, dial_timeout_ms, read_timeout_ms, write_timeout_ms,
    produce_required_acks, produce_idempotence, produce_retry_max, produce_retry_backoff_ms, produce_compression, produce_partitioner, produce_max_record_bytes, produce_max_request_bytes, secret_ref,
	    description, readonly, enabled, created_at, updated_at
) VALUES (%s)
ON CONFLICT(id) DO NOTHING
`, placeholders(30)),
		cluster.ID,
		cluster.Name,
		cluster.BootstrapServers,
		cluster.TLSEnabled,
		cluster.TLSServerName,
		cluster.TLSMinVersion,
		cluster.SASLMechanism,
		cluster.KafkaVersion,
		cluster.ClientID,
		cluster.RackID,
		cluster.MetadataRefresh.Milliseconds(),
		cluster.MetadataRetryMax,
		cluster.MetadataBackoff.Milliseconds(),
		cluster.DialTimeout.Milliseconds(),
		cluster.ReadTimeout.Milliseconds(),
		cluster.WriteTimeout.Milliseconds(),
		cluster.ProduceRequiredAcks,
		cluster.ProduceIdempotence,
		cluster.ProduceRetryMax,
		cluster.ProduceRetryBackoff.Milliseconds(),
		cluster.ProduceCompression,
		cluster.ProducePartitioner,
		cluster.ProduceMaxRecordBytes,
		cluster.ProduceMaxRequestBytes,
		cluster.SecretRef,
		cluster.Description,
		cluster.ReadOnly,
		cluster.Enabled,
		now,
		now,
	)
	if err != nil {
		return false, fmt.Errorf("insert initial cluster %s: %w", cluster.ID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read initial cluster %s insert result: %w", cluster.ID, err)
	}
	return affected > 0, nil
}

func (s *Store) SaveClusterWithSecret(ctx context.Context, cluster Cluster, secret *KafkaSecret) error {
	if err := validateCluster(cluster); err != nil {
		return err
	}
	if secret != nil {
		if secret.Ref == "" {
			return fmt.Errorf("kafka secret ref is required")
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin save cluster %s: %w", cluster.ID, err)
	}
	defer tx.Rollback()

	if secret != nil {
		if err := upsertKafkaSecret(ctx, tx, *secret); err != nil {
			return err
		}
	}
	if err := upsertCluster(ctx, tx, cluster); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit save cluster %s: %w", cluster.ID, err)
	}
	return nil
}

func (s *Store) DeleteClusterWithLocalSecret(ctx context.Context, cluster Cluster) error {
	if cluster.ID == "" {
		return fmt.Errorf("cluster id is required")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete cluster %s: %w", cluster.ID, err)
	}
	defer tx.Rollback()

	if err := deleteCluster(ctx, tx, cluster.ID); err != nil {
		return err
	}
	if IsLocalKafkaSecretRefForCluster(cluster.SecretRef, cluster.ID) {
		if err := deleteKafkaSecret(ctx, tx, cluster.SecretRef); err != nil && err != ErrNotFound {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete cluster %s: %w", cluster.ID, err)
	}
	return nil
}

func upsertCluster(ctx context.Context, exec sqlExecutor, cluster Cluster) error {
	now := dbTimeNow()
	if err := validateCluster(cluster); err != nil {
		return err
	}

	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO clusters (
    id, name, bootstrap_servers, tls_enabled, tls_server_name, tls_min_version, sasl_mechanism, kafka_version,
    client_id, rack_id, metadata_refresh_ms, metadata_retry_max, metadata_backoff_ms, dial_timeout_ms, read_timeout_ms, write_timeout_ms,
    produce_required_acks, produce_idempotence, produce_retry_max, produce_retry_backoff_ms, produce_compression, produce_partitioner, produce_max_record_bytes, produce_max_request_bytes, secret_ref,
	    description, readonly, enabled, created_at, updated_at
) VALUES (%s)
ON CONFLICT(id) DO UPDATE SET
    name = excluded.name,
    bootstrap_servers = excluded.bootstrap_servers,
	tls_enabled = excluded.tls_enabled,
	tls_server_name = excluded.tls_server_name,
	tls_min_version = excluded.tls_min_version,
	sasl_mechanism = excluded.sasl_mechanism,
	kafka_version = excluded.kafka_version,
	client_id = excluded.client_id,
	rack_id = excluded.rack_id,
	metadata_refresh_ms = excluded.metadata_refresh_ms,
	metadata_retry_max = excluded.metadata_retry_max,
	metadata_backoff_ms = excluded.metadata_backoff_ms,
	dial_timeout_ms = excluded.dial_timeout_ms,
	read_timeout_ms = excluded.read_timeout_ms,
	write_timeout_ms = excluded.write_timeout_ms,
	produce_required_acks = excluded.produce_required_acks,
	produce_idempotence = excluded.produce_idempotence,
	produce_retry_max = excluded.produce_retry_max,
	produce_retry_backoff_ms = excluded.produce_retry_backoff_ms,
	produce_compression = excluded.produce_compression,
	produce_partitioner = excluded.produce_partitioner,
	produce_max_record_bytes = excluded.produce_max_record_bytes,
	produce_max_request_bytes = excluded.produce_max_request_bytes,
    secret_ref = excluded.secret_ref,
    description = excluded.description,
    readonly = excluded.readonly,
    enabled = excluded.enabled,
    updated_at = excluded.updated_at
`, placeholders(30)),
		cluster.ID,
		cluster.Name,
		cluster.BootstrapServers,
		cluster.TLSEnabled,
		cluster.TLSServerName,
		cluster.TLSMinVersion,
		cluster.SASLMechanism,
		cluster.KafkaVersion,
		cluster.ClientID,
		cluster.RackID,
		cluster.MetadataRefresh.Milliseconds(),
		cluster.MetadataRetryMax,
		cluster.MetadataBackoff.Milliseconds(),
		cluster.DialTimeout.Milliseconds(),
		cluster.ReadTimeout.Milliseconds(),
		cluster.WriteTimeout.Milliseconds(),
		cluster.ProduceRequiredAcks,
		cluster.ProduceIdempotence,
		cluster.ProduceRetryMax,
		cluster.ProduceRetryBackoff.Milliseconds(),
		cluster.ProduceCompression,
		cluster.ProducePartitioner,
		cluster.ProduceMaxRecordBytes,
		cluster.ProduceMaxRequestBytes,
		cluster.SecretRef,
		cluster.Description,
		cluster.ReadOnly,
		cluster.Enabled,
		now,
		now,
	)
	if err != nil {
		return fmt.Errorf("upsert cluster %s: %w", cluster.ID, err)
	}
	return nil
}

func (s *Store) ListClusters(ctx context.Context) ([]Cluster, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT `+clusterSelectColumns+`
FROM clusters
ORDER BY `+caseInsensitiveOrder("name"))
	if err != nil {
		return nil, fmt.Errorf("list clusters: %w", err)
	}
	defer rows.Close()

	var clusters []Cluster
	for rows.Next() {
		cluster, err := scanCluster(rows)
		if err != nil {
			return nil, err
		}
		clusters = append(clusters, cluster)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate clusters: %w", err)
	}
	return clusters, nil
}

func (s *Store) GetCluster(ctx context.Context, id string) (Cluster, error) {
	row := s.db.QueryRowContext(ctx, fmt.Sprintf(`
SELECT `+clusterSelectColumns+`
FROM clusters
WHERE id = %s
`, placeholder(1)), id)

	cluster, err := scanCluster(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return Cluster{}, ErrNotFound
		}
		return Cluster{}, err
	}
	return cluster, nil
}

func (s *Store) DeleteCluster(ctx context.Context, id string) error {
	return deleteCluster(ctx, s.db, id)
}

func deleteCluster(ctx context.Context, exec sqlExecutor, id string) error {
	if id == "" {
		return fmt.Errorf("cluster id is required")
	}

	result, err := exec.ExecContext(ctx, fmt.Sprintf(`DELETE FROM clusters WHERE id = %s`, placeholder(1)), id)
	if err != nil {
		return fmt.Errorf("delete cluster %s: %w", id, err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete cluster %s: %w", id, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}
