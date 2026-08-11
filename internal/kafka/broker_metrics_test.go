package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestAggregateBrokerReplicaMetrics(t *testing.T) {
	metrics := aggregateBrokerReplicaMetrics([]BrokerLogDirectoryReplica{
		{BrokerID: 2, Path: "/data-a", Topic: "orders", Partition: 0, SizeBytes: 100, OffsetLag: 7, TotalBytes: 1000, UsableBytes: 400},
		{BrokerID: 2, Path: "/data-a", Topic: "payments", Partition: 0, SizeBytes: 200, OffsetLag: 0, TotalBytes: 1000, UsableBytes: 400},
		{BrokerID: 2, Path: "/data-b", Topic: "orders", Partition: 1, SizeBytes: 300, OffsetLag: 3, Temporary: true, TotalBytes: 2000, UsableBytes: 500},
		{BrokerID: 1, Path: "/data", Topic: "orders", Partition: 0, SizeBytes: 50, TotalBytes: 500, UsableBytes: 250},
	})
	if len(metrics) != 2 || metrics[0].BrokerID != 1 || metrics[1].BrokerID != 2 {
		t.Fatalf("metrics order = %#v", metrics)
	}
	broker := metrics[1]
	if broker.LogDirectoryCount != 2 || broker.ReplicaCount != 3 || broker.LaggingReplicaCount != 2 || broker.FutureReplicaCount != 1 {
		t.Fatalf("broker counts = %#v", broker)
	}
	if broker.TotalOffsetLag != 10 || broker.MaxOffsetLag != 7 || broker.ReplicaSizeBytes != 600 {
		t.Fatalf("broker replica metrics = %#v", broker)
	}
	if broker.TotalBytes != 3000 || broker.UsableBytes != 900 {
		t.Fatalf("broker disk capacity was not deduplicated by path: %#v", broker)
	}
}

func TestMaximumDescribeLogDirsVersion(t *testing.T) {
	tests := []struct {
		version sarama.KafkaVersion
		want    int16
	}{
		{sarama.V1_0_0_0, 0},
		{sarama.V2_0_0_0, 1},
		{sarama.V2_6_0_0, 2},
		{sarama.V3_2_0_0, 3},
		{sarama.V3_3_0_0, 4},
	}
	for _, test := range tests {
		if got := maximumDescribeLogDirsVersion(test.version); got != test.want {
			t.Errorf("maximumDescribeLogDirsVersion(%s) = %d, want %d", test.version, got, test.want)
		}
	}
}

func TestUsesDefaultKafkaVersion(t *testing.T) {
	for _, value := range []string{"", "default", "AUTO", " auto "} {
		if !usesDefaultKafkaVersion(value) {
			t.Errorf("usesDefaultKafkaVersion(%q) = false", value)
		}
	}
	if usesDefaultKafkaVersion("3.3.0") {
		t.Error("explicit Kafka version must not be treated as default")
	}
}
