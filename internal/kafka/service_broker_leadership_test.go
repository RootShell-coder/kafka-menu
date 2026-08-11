package kafka

import (
	"context"
	"testing"
)

func TestListBrokerLeadershipMetricsCountsPreferredLeaders(t *testing.T) {
	admin := &fakeAdmin{
		topics: []TopicSummary{{Name: "orders"}, {Name: "payments"}},
		topicDetails: []TopicDetail{
			{Name: "orders", Partitions: []PartitionDetail{{ID: 0, Leader: 1, Replicas: []int32{1, 2}}, {ID: 1, Leader: 2, Replicas: []int32{1, 2}}}},
			{Name: "payments", Partitions: []PartitionDetail{{ID: 0, Leader: 1, Replicas: []int32{2, 1}}}},
		},
	}
	service := NewService(fakeFactory{admin: admin})
	metrics, err := service.ListBrokerLeadershipMetrics(context.Background(), ClusterConfig{Name: "Local", BootstrapServers: []string{"localhost:9092"}}, []int32{1, 2, 3})
	if err != nil {
		t.Fatalf("list leadership metrics: %v", err)
	}
	if len(metrics) != 3 || metrics[0].LeaderCount != 2 || metrics[0].PreferredLeaderCount != 1 || metrics[1].LeaderCount != 1 || metrics[1].PreferredLeaderCount != 0 || metrics[2].LeaderCount != 0 {
		t.Fatalf("metrics=%+v", metrics)
	}
}
