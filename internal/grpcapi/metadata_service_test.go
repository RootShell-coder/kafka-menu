package grpcapi

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestMetadataServiceReturnsOverviewAndTopics(t *testing.T) {
	kafkaReader := &fakeKafkaReader{
		info: kafka.ClusterInfo{
			ClusterName:  "Local Kafka",
			ControllerID: 1,
			Brokers:      []kafka.Broker{{ID: 1}, {ID: 2}, {ID: 3}},
			Topics: []kafka.TopicSummary{
				{Name: "orders", PartitionCount: 6},
				{Name: "__consumer_offsets", PartitionCount: 50, Internal: true},
			},
			Groups: []kafka.ConsumerGroupSummary{{GroupID: "workers"}},
		},
		topics: []kafka.TopicSummary{{
			Name:              "orders",
			PartitionCount:    6,
			ReplicationFactor: 3,
			Configs:           map[string]string{"cleanup.policy": "delete", "retention.ms": "604800000"},
		}},
	}
	clusters := NewClusterService(ClusterServiceOptions{
		DefaultCluster: kafka.ClusterConfig{
			ID:               "local",
			Name:             "Local Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: kafkaReader})

	overview, err := service.GetOverview(context.Background(), GetOverviewRequest{})
	if err != nil {
		t.Fatalf("get overview: %v", err)
	}
	if overview.BrokerCount != 3 || overview.TopicCount != 2 || !overview.ReadOnly {
		t.Fatalf("unexpected overview: %#v", overview)
	}

	topics, err := service.ListTopics(context.Background(), ListTopicsRequest{})
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	if topics.Page.TotalSize != 1 || len(topics.Topics) != 1 {
		t.Fatalf("unexpected topics response: %#v", topics)
	}
	if topics.Topics[0].CleanupPolicy != "delete" || topics.Topics[0].Retention != "604800000" {
		t.Fatalf("topic configs not mapped: %#v", topics.Topics[0])
	}
	if topics.SnapshotVersion == "" {
		t.Fatal("snapshot version should be present")
	}
}

func TestMetadataServiceListTopicsFiltersSortsAndPages(t *testing.T) {
	reader := &fakeKafkaReader{topics: []kafka.TopicSummary{
		{Name: "orders-a", PartitionCount: 2},
		{Name: "payments", PartitionCount: 9},
		{Name: "orders-b", PartitionCount: 5},
	}}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: reader})
	page, err := service.ListTopics(context.Background(), ListTopicsRequest{Page: PageRequest{PageSize: 1, Filter: "orders", Sort: "partitions desc"}})
	if err != nil || page.Page.TotalSize != 2 || len(page.Topics) != 1 || page.Topics[0].Name != "orders-b" || page.Page.NextPageToken == "" {
		t.Fatalf("page=%#v err=%v", page, err)
	}
}

func TestMetadataServiceBuildsWatchSnapshot(t *testing.T) {
	kafkaReader := &fakeKafkaReader{
		info: kafka.ClusterInfo{
			ClusterName: "Local Kafka",
			Brokers:     []kafka.Broker{{ID: 1}},
			Topics:      []kafka.TopicSummary{{Name: "orders", PartitionCount: 3}},
		},
		topics: []kafka.TopicSummary{{Name: "orders", PartitionCount: 3, ReplicationFactor: 3}},
	}
	clusters := NewClusterService(ClusterServiceOptions{})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: kafkaReader})

	snapshot, err := service.WatchMetadataSnapshot(context.Background(), WatchMetadataRequest{Resources: []string{"topics"}})
	if err != nil {
		t.Fatalf("watch metadata snapshot: %v", err)
	}
	if snapshot.SnapshotVersion == "" {
		t.Fatal("snapshot version should be present")
	}
	if len(snapshot.ChangedResources) != 1 || snapshot.ChangedResources[0] != "topics" {
		t.Fatalf("changed resources = %#v, want topics", snapshot.ChangedResources)
	}
	if len(snapshot.Topics) != 1 || snapshot.Topics[0].Name != "orders" {
		t.Fatalf("unexpected snapshot topics: %#v", snapshot.Topics)
	}
}

func TestMetadataServiceListBrokerStorageUsesCursorAndBrokerFilter(t *testing.T) {
	kafkaReader := &fakeKafkaReader{brokerStorage: kafka.BrokerLogDirectoryPage{
		Replicas: []kafka.BrokerLogDirectoryReplica{{BrokerID: 2, Path: "/data", Topic: "orders", Partition: 0, SizeBytes: 42}},
		Total:    4, NextOffset: 2,
	}}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: kafkaReader})
	response, err := service.ListBrokerStorage(context.Background(), ListBrokerStorageRequest{BrokerIDs: []int32{2}, Page: PageRequest{PageSize: 1, PageToken: "MQ"}})
	if err != nil {
		t.Fatalf("list broker storage: %v", err)
	}
	if len(response.Replicas) != 1 || response.Page.TotalSize != 4 || response.Page.NextPageToken != "Mg" {
		t.Fatalf("unexpected response: %#v", response)
	}
	if kafkaReader.lastBrokerStorageRequest.Offset != 1 || kafkaReader.lastBrokerStorageRequest.Limit != 1 || kafkaReader.lastBrokerStorageRequest.BrokerIDs[0] != 2 {
		t.Fatalf("unexpected request: %#v", kafkaReader.lastBrokerStorageRequest)
	}
}

func TestMetadataServiceListConsumerGroupsFiltersSortsAndPages(t *testing.T) {
	reader := &fakeKafkaReader{consumerGroups: []kafka.ConsumerGroupSummary{
		{GroupID: "orders-a", State: "Stable", Members: 1},
		{GroupID: "payments", State: "Empty"},
		{GroupID: "orders-b", State: "Stable", Members: 3},
	}, consumerBatchOffsets: map[string][]kafka.GroupOffsetSummary{
		"orders-a": {{GroupID: "orders-a", Topic: "orders", Partition: 0, Lag: 2}},
		"orders-b": {{GroupID: "orders-b", Topic: "orders", Partition: 0, Lag: 9}},
	}}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: reader})
	first, err := service.ListConsumerGroups(context.Background(), ListConsumerGroupsRequest{Page: PageRequest{PageSize: 1, Filter: "orders", Sort: "members desc"}})
	if err != nil || first.Page.TotalSize != 2 || len(first.Groups) != 1 || first.Groups[0].GroupID != "orders-b" || !first.Groups[0].LagAvailable || first.Groups[0].TotalLag != 9 || first.Page.NextPageToken == "" {
		t.Fatalf("first page=%#v err=%v", first, err)
	}
	if len(reader.lastConsumerBatchGroups) != 1 || reader.lastConsumerBatchGroups[0] != "orders-b" {
		t.Fatalf("batch groups = %#v", reader.lastConsumerBatchGroups)
	}
	second, err := service.ListConsumerGroups(context.Background(), ListConsumerGroupsRequest{Page: PageRequest{PageSize: 1, Filter: "orders", Sort: "members desc", PageToken: first.Page.NextPageToken}})
	if err != nil || len(second.Groups) != 1 || second.Groups[0].GroupID != "orders-a" || second.Page.NextPageToken != "" {
		t.Fatalf("second page=%#v err=%v", second, err)
	}
}

func TestMetadataServiceListConsumerGroupsDegradesWhenBatchLagFails(t *testing.T) {
	reader := &fakeKafkaReader{
		consumerGroups:          []kafka.ConsumerGroupSummary{{GroupID: "orders", State: "Stable"}},
		consumerBatchOffsetsErr: errors.New("offset fetch denied"),
	}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: reader})
	response, err := service.ListConsumerGroups(context.Background(), ListConsumerGroupsRequest{})
	if err != nil || len(response.Groups) != 1 || response.Groups[0].LagAvailable || response.LagError == "" || strings.Contains(response.LagError, "denied") {
		t.Fatalf("response=%#v err=%v", response, err)
	}
}

func TestMetadataServiceListConsumerGroupOffsetsPagesPartitions(t *testing.T) {
	reader := &fakeKafkaReader{consumerOffsets: []kafka.GroupOffsetSummary{{GroupID: "workers", Topic: "orders", Partition: 0, Current: 10, Lag: 5}, {GroupID: "workers", Topic: "orders", Partition: 1, Current: 12, Lag: 1}}}
	clusters := NewClusterService(ClusterServiceOptions{DefaultCluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}})
	service := NewMetadataService(MetadataServiceOptions{Clusters: clusters, Kafka: reader})
	page, err := service.ListConsumerGroupOffsets(context.Background(), ListConsumerGroupOffsetsRequest{GroupID: "workers", Page: PageRequest{PageSize: 1, Sort: "lag desc"}})
	if err != nil || page.Page.TotalSize != 2 || len(page.Offsets) != 1 || page.Offsets[0].Partition != 0 || page.Page.NextPageToken == "" {
		t.Fatalf("page=%#v err=%v", page, err)
	}
}
