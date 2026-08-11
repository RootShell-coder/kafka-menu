package kafka

import (
	"context"
	"fmt"
)

const leadershipTopicBatchSize = 500

// ListBrokerLeadershipMetrics returns one bounded metadata snapshot. Callers
// persist it before exposing the values from read-only HTTP handlers.
func (s Service) ListBrokerLeadershipMetrics(ctx context.Context, cfg ClusterConfig, brokerIDs []int32) ([]BrokerLeadershipMetrics, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]BrokerLeadershipMetrics, error) {
		topics, err := admin.ListTopics()
		if err != nil {
			return nil, fmt.Errorf("list topics for leadership metrics: %w", err)
		}
		counts := make(map[int32]*BrokerLeadershipMetrics, len(brokerIDs))
		for _, brokerID := range brokerIDs {
			counts[brokerID] = &BrokerLeadershipMetrics{BrokerID: brokerID}
		}
		names := make([]string, 0, len(topics))
		for _, topic := range topics {
			names = append(names, topic.Name)
		}
		for start := 0; start < len(names); start += leadershipTopicBatchSize {
			end := min(start+leadershipTopicBatchSize, len(names))
			details, err := admin.DescribeTopics(names[start:end])
			if err != nil {
				return nil, fmt.Errorf("describe topics for leadership metrics: %w", err)
			}
			for _, topic := range details {
				for _, partition := range topic.Partitions {
					metrics := counts[partition.Leader]
					if metrics == nil {
						continue
					}
					metrics.LeaderCount++
					if len(partition.Replicas) > 0 && partition.Replicas[0] == partition.Leader {
						metrics.PreferredLeaderCount++
					}
				}
			}
		}
		result := make([]BrokerLeadershipMetrics, 0, len(brokerIDs))
		for _, brokerID := range brokerIDs {
			result = append(result, *counts[brokerID])
		}
		return result, nil
	})
}
