package storage

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

type ClusterCapabilitySnapshot struct {
	ClusterID              string
	ConfiguredKafkaVersion string
	Compatible             bool
	CompatibilityError     string
	Mixed                  bool
	ObservedBrokerCount    int
	SuccessfulBrokerCount  int
	ProfilesJSON           []byte
	CommonAPIsJSON         []byte
	ProbedAt               time.Time
	ExpiresAt              time.Time
	Source                 string
}

func (s *Store) PutClusterCapabilitySnapshot(ctx context.Context, item ClusterCapabilitySnapshot) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO cluster_capability_snapshots
(cluster_id, configured_kafka_version, compatible, compatibility_error, mixed, observed_broker_count, successful_broker_count, profiles_json, common_apis_json, probed_at, expires_at, source)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
ON CONFLICT (cluster_id) DO UPDATE SET configured_kafka_version=excluded.configured_kafka_version, compatible=excluded.compatible,
compatibility_error=excluded.compatibility_error, mixed=excluded.mixed, observed_broker_count=excluded.observed_broker_count,
successful_broker_count=excluded.successful_broker_count, profiles_json=excluded.profiles_json, common_apis_json=excluded.common_apis_json,
probed_at=excluded.probed_at, expires_at=excluded.expires_at, source=excluded.source`, item.ClusterID, item.ConfiguredKafkaVersion,
		item.Compatible, item.CompatibilityError, item.Mixed, item.ObservedBrokerCount, item.SuccessfulBrokerCount, item.ProfilesJSON,
		item.CommonAPIsJSON, item.ProbedAt.UTC(), item.ExpiresAt.UTC(), item.Source)
	if err != nil {
		return fmt.Errorf("store cluster capability snapshot %s: %w", item.ClusterID, err)
	}
	return nil
}

func (s *Store) GetClusterCapabilitySnapshot(ctx context.Context, clusterID string) (ClusterCapabilitySnapshot, error) {
	var item ClusterCapabilitySnapshot
	err := s.db.QueryRowContext(ctx, `SELECT cluster_id, configured_kafka_version, compatible, compatibility_error, mixed,
observed_broker_count, successful_broker_count, profiles_json, common_apis_json, probed_at, expires_at, source
FROM cluster_capability_snapshots WHERE cluster_id=$1`, clusterID).Scan(&item.ClusterID, &item.ConfiguredKafkaVersion, &item.Compatible,
		&item.CompatibilityError, &item.Mixed, &item.ObservedBrokerCount, &item.SuccessfulBrokerCount, &item.ProfilesJSON, &item.CommonAPIsJSON,
		&item.ProbedAt, &item.ExpiresAt, &item.Source)
	if err == sql.ErrNoRows {
		return ClusterCapabilitySnapshot{}, err
	}
	if err != nil {
		return ClusterCapabilitySnapshot{}, fmt.Errorf("load cluster capability snapshot %s: %w", clusterID, err)
	}
	return item, nil
}

func (s *Store) DeleteClusterCapabilitySnapshot(ctx context.Context, clusterID string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM cluster_capability_snapshots WHERE cluster_id=$1`, clusterID)
	if err != nil {
		return fmt.Errorf("delete cluster capability snapshot %s: %w", clusterID, err)
	}
	return nil
}

func (s *Store) MarkClusterCapabilitySnapshotStale(ctx context.Context, clusterID, source string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE cluster_capability_snapshots SET expires_at=$2, source=$3 WHERE cluster_id=$1`, clusterID, time.Now().UTC(), source)
	if err != nil {
		return fmt.Errorf("mark cluster capability snapshot stale %s: %w", clusterID, err)
	}
	return nil
}
