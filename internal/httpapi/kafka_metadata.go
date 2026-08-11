package httpapi

import (
	"context"
	"fmt"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func (s Server) loadClusterInfo(ctx context.Context) (kafka.ClusterInfo, error) {
	if s.kafka == nil {
		return kafka.ClusterInfo{}, fmt.Errorf("kafka metadata service is not configured")
	}
	cluster := s.activeCluster(ctx).Kafka
	info, err := s.kafka.TestConnection(ctx, cluster)
	if err == nil && len(info.Brokers) > 0 {
		s.storeBrokerTopology(ctx, cluster.ID, info.Brokers)
	}
	return info, err
}
