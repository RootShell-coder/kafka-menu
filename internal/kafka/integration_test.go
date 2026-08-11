package kafka

import (
	"context"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
)

const integrationKafkaBootstrapEnv = "KAFKAMENU_INTEGRATION_KAFKA_BOOTSTRAP"
const integrationKafkaVersionEnv = "KAFKAMENU_INTEGRATION_KAFKA_VERSION"

func integrationKafkaConfig(t *testing.T) ClusterConfig {
	t.Helper()
	bootstrap := strings.TrimSpace(os.Getenv(integrationKafkaBootstrapEnv))
	version := strings.TrimSpace(os.Getenv(integrationKafkaVersionEnv))
	if bootstrap == "" || version == "" {
		t.Skipf("set %s and %s to run this test against a Kafka cluster", integrationKafkaBootstrapEnv, integrationKafkaVersionEnv)
	}
	return ClusterConfig{
		Name:             "integration-local",
		BootstrapServers: SplitBootstrapServers(bootstrap),
		KafkaVersion:     version,
		Timeout:          15 * time.Second,
	}
}

func TestIntegrationSaramaListTopicsMetadataOnly(t *testing.T) {
	service := NewService(SaramaAdminFactory{})
	defer service.Close()
	topics, err := service.ListTopics(context.Background(), integrationKafkaConfig(t))
	if err != nil {
		t.Fatalf("list topics through sarama metadata path: %v", err)
	}

	if !sort.SliceIsSorted(topics, func(i, j int) bool {
		return topics[i].Name < topics[j].Name
	}) {
		t.Fatalf("topics are not sorted: %#v", topics)
	}
	for _, topic := range topics {
		if strings.TrimSpace(topic.Name) == "" {
			t.Fatalf("topic name is empty: %#v", topic)
		}
		if topic.PartitionCount < 0 {
			t.Fatalf("topic %q has negative partition count: %d", topic.Name, topic.PartitionCount)
		}
		if topic.ReplicationFactor < 0 {
			t.Fatalf("topic %q has negative replication factor: %d", topic.Name, topic.ReplicationFactor)
		}
	}
}

func TestIntegrationSaramaListAPIVersions(t *testing.T) {
	service := NewService(SaramaAdminFactory{})
	defer service.Close()
	versions, err := service.ListAPIVersions(context.Background(), integrationKafkaConfig(t))
	if err != nil {
		t.Fatalf("list API versions through sarama broker path: %v", err)
	}
	if len(versions) == 0 {
		t.Fatal("expected at least one broker API version entry")
	}
	for _, version := range versions {
		if version.BrokerID < 0 {
			t.Fatalf("broker id is negative: %#v", version)
		}
		if strings.TrimSpace(version.BrokerAddr) == "" {
			t.Fatalf("broker address is empty: %#v", version)
		}
		if version.MaxVersion < version.MinVersion {
			t.Fatalf("invalid API version range: %#v", version)
		}
	}
}
