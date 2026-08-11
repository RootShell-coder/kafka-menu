package storage

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type BrokerTopologyEntry struct {
	BrokerID             int32
	Address              string
	Host                 string
	Port                 string
	Rack                 string
	Controller           bool
	StatusKnown          bool
	Connected            bool
	LatencyAvailable     bool
	LatencyMilliseconds  int64
	ConnectionError      string
	CheckedAt            *time.Time
	MetricsAvailable     bool
	LogDirectoryCount    int
	ReplicaCount         int
	LaggingReplicaCount  int
	FutureReplicaCount   int
	TotalOffsetLag       int64
	MaxOffsetLag         int64
	ReplicaSizeBytes     int64
	TotalBytes           int64
	UsableBytes          int64
	MetricsCheckedAt     *time.Time
	LeadershipAvailable  bool
	LeaderCount          int
	PreferredLeaderCount int
	LeadershipCheckedAt  *time.Time
	UpdatedAt            time.Time
}

func (s *Store) ReplaceBrokerTopology(ctx context.Context, clusterID string, brokers []BrokerTopologyEntry) error {
	if len(brokers) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin broker topology replacement: %w", err)
	}
	defer tx.Rollback()
	for _, broker := range brokers {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO cluster_broker_topology(
    cluster_id, broker_id, address, host, port, rack, controller,
    status_known, connected, latency_available, latency_ms, connection_error, checked_at, updated_at
)
VALUES (%s)
ON CONFLICT(cluster_id, broker_id) DO UPDATE SET
    address = EXCLUDED.address,
    host = EXCLUDED.host,
    port = EXCLUDED.port,
    rack = EXCLUDED.rack,
    controller = EXCLUDED.controller,
    updated_at = EXCLUDED.updated_at
`, placeholders(14)), clusterID, broker.BrokerID, broker.Address, broker.Host, broker.Port, broker.Rack, broker.Controller,
			broker.StatusKnown, broker.Connected, broker.LatencyAvailable, broker.LatencyMilliseconds, broker.ConnectionError, broker.CheckedAt, dbTimeNow()); err != nil {
			return fmt.Errorf("insert broker %d topology: %w", broker.BrokerID, err)
		}
	}
	deleteArgs := make([]any, 0, len(brokers)+1)
	deleteArgs = append(deleteArgs, clusterID)
	brokerPlaceholders := make([]string, 0, len(brokers))
	for index, broker := range brokers {
		brokerPlaceholders = append(brokerPlaceholders, placeholder(index+2))
		deleteArgs = append(deleteArgs, broker.BrokerID)
	}
	deleteQuery := fmt.Sprintf("DELETE FROM cluster_broker_topology WHERE cluster_id = %s AND broker_id NOT IN (%s)", placeholder(1), strings.Join(brokerPlaceholders, ", "))
	if _, err := tx.ExecContext(ctx, deleteQuery, deleteArgs...); err != nil {
		return fmt.Errorf("delete brokers absent from authoritative topology: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit broker topology replacement: %w", err)
	}
	return nil
}

func (s *Store) GetBrokerTopology(ctx context.Context, clusterID string) ([]BrokerTopologyEntry, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT broker_id, address, host, port, rack, controller,
       status_known, connected, latency_available, latency_ms, connection_error, checked_at,
       metrics_available, log_directory_count, replica_count, lagging_replica_count,
       future_replica_count, total_offset_lag, max_offset_lag, replica_size_bytes,
       total_bytes, usable_bytes, metrics_checked_at,
       leadership_available, leader_count, preferred_leader_count, leadership_checked_at,
       updated_at
FROM cluster_broker_topology
WHERE cluster_id = %s
ORDER BY broker_id
`, placeholder(1)), clusterID)
	if err != nil {
		return nil, fmt.Errorf("query broker topology: %w", err)
	}
	defer rows.Close()
	var brokers []BrokerTopologyEntry
	for rows.Next() {
		var broker BrokerTopologyEntry
		if err := rows.Scan(&broker.BrokerID, &broker.Address, &broker.Host, &broker.Port, &broker.Rack, &broker.Controller,
			&broker.StatusKnown, &broker.Connected, &broker.LatencyAvailable, &broker.LatencyMilliseconds, &broker.ConnectionError, &broker.CheckedAt,
			&broker.MetricsAvailable, &broker.LogDirectoryCount, &broker.ReplicaCount, &broker.LaggingReplicaCount,
			&broker.FutureReplicaCount, &broker.TotalOffsetLag, &broker.MaxOffsetLag, &broker.ReplicaSizeBytes,
			&broker.TotalBytes, &broker.UsableBytes, &broker.MetricsCheckedAt,
			&broker.LeadershipAvailable, &broker.LeaderCount, &broker.PreferredLeaderCount, &broker.LeadershipCheckedAt,
			&broker.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan broker topology: %w", err)
		}
		brokers = append(brokers, broker)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate broker topology: %w", err)
	}
	return brokers, nil
}

func (s *Store) UpdateBrokerMetrics(ctx context.Context, clusterID string, metrics BrokerTopologyEntry) error {
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
UPDATE cluster_broker_topology
SET metrics_available = %s,
    log_directory_count = %s,
    replica_count = %s,
    lagging_replica_count = %s,
    future_replica_count = %s,
    total_offset_lag = %s,
    max_offset_lag = %s,
    replica_size_bytes = %s,
    total_bytes = %s,
    usable_bytes = %s,
    metrics_checked_at = %s,
    updated_at = %s
WHERE cluster_id = %s AND broker_id = %s
`, placeholder(1), placeholder(2), placeholder(3), placeholder(4), placeholder(5), placeholder(6), placeholder(7), placeholder(8), placeholder(9), placeholder(10), placeholder(11), placeholder(12), placeholder(13), placeholder(14)),
		metrics.MetricsAvailable, metrics.LogDirectoryCount, metrics.ReplicaCount, metrics.LaggingReplicaCount,
		metrics.FutureReplicaCount, metrics.TotalOffsetLag, metrics.MaxOffsetLag, metrics.ReplicaSizeBytes,
		metrics.TotalBytes, metrics.UsableBytes, metrics.MetricsCheckedAt, dbTimeNow(), clusterID, metrics.BrokerID)
	if err != nil {
		return fmt.Errorf("update broker %d metrics: %w", metrics.BrokerID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read broker %d metrics update result: %w", metrics.BrokerID, err)
	}
	if rows == 0 {
		return fmt.Errorf("update broker %d metrics: topology entry was not found", metrics.BrokerID)
	}
	return nil
}

func (s *Store) UpdateBrokerProbe(ctx context.Context, clusterID string, broker BrokerTopologyEntry) error {
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
UPDATE cluster_broker_topology
SET status_known = %s,
    connected = %s,
    latency_available = %s,
    latency_ms = %s,
    connection_error = %s,
    checked_at = %s,
    updated_at = %s
WHERE cluster_id = %s AND broker_id = %s
`, placeholder(1), placeholder(2), placeholder(3), placeholder(4), placeholder(5), placeholder(6), placeholder(7), placeholder(8), placeholder(9)), broker.StatusKnown, broker.Connected, broker.LatencyAvailable, broker.LatencyMilliseconds,
		broker.ConnectionError, broker.CheckedAt, dbTimeNow(), clusterID, broker.BrokerID)
	if err != nil {
		return fmt.Errorf("update broker %d probe state: %w", broker.BrokerID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read broker %d probe update result: %w", broker.BrokerID, err)
	}
	if rows == 0 {
		return fmt.Errorf("update broker %d probe state: topology entry was not found", broker.BrokerID)
	}
	return nil
}
