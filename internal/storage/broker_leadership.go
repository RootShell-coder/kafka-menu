package storage

import (
	"context"
	"fmt"
)

func (s *Store) UpdateBrokerLeadership(ctx context.Context, clusterID string, metrics BrokerTopologyEntry) error {
	result, err := s.db.ExecContext(ctx, fmt.Sprintf(`
UPDATE cluster_broker_topology
SET leadership_available = %s,
    leader_count = %s,
    preferred_leader_count = %s,
    leadership_checked_at = %s,
    updated_at = %s
WHERE cluster_id = %s AND broker_id = %s
`, placeholder(1), placeholder(2), placeholder(3), placeholder(4), placeholder(5), placeholder(6), placeholder(7)),
		metrics.LeadershipAvailable, metrics.LeaderCount, metrics.PreferredLeaderCount,
		metrics.LeadershipCheckedAt, dbTimeNow(), clusterID, metrics.BrokerID)
	if err != nil {
		return fmt.Errorf("update broker %d leadership metrics: %w", metrics.BrokerID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read broker %d leadership update result: %w", metrics.BrokerID, err)
	}
	if rows == 0 {
		return fmt.Errorf("update broker %d leadership metrics: topology entry was not found", metrics.BrokerID)
	}
	return nil
}
