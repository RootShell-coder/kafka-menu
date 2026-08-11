package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestServiceTestConnection(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			brokers: []Broker{{ID: 1, Addr: "localhost:9092"}},
			topics:  []TopicSummary{{Name: "orders", PartitionCount: 3, ReplicationFactor: 1}},
			groups:  []ConsumerGroupSummary{{GroupID: "orders-ui", State: "Stable", Members: 1}},
		},
	})

	info, err := service.TestConnection(context.Background(), ClusterConfig{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("test connection: %v", err)
	}
	if len(info.Brokers) != 1 {
		t.Fatalf("expected 1 broker, got %d", len(info.Brokers))
	}
	if len(info.Topics) != 1 || info.Topics[0].Name != "orders" {
		t.Fatalf("unexpected topics: %#v", info.Topics)
	}
	if len(info.Groups) != 1 || info.Groups[0].GroupID != "orders-ui" {
		t.Fatalf("unexpected consumer groups: %#v", info.Groups)
	}
	cached, _, ok := service.brokerTopologyCache.get("local")
	if !ok || len(cached) != 1 || cached[0].ID != 1 {
		t.Fatalf("connection check did not cache broker topology: %#v", cached)
	}
}

func TestServiceTestConnectionUsesAuthoritativeControllerBeforeSnapshot(t *testing.T) {
	admin := &fakeAdmin{
		brokers:      []Broker{{ID: 1}, {ID: 2}, {ID: 3}},
		controllerID: 3,
	}
	service := NewService(fakeFactory{admin: admin})
	config := ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka-1:9092"}, Timeout: time.Second}

	assertController := func(want int32) {
		t.Helper()
		info, err := service.TestConnection(context.Background(), config)
		if err != nil {
			t.Fatalf("test connection: %v", err)
		}
		if info.ControllerID != want {
			t.Fatalf("controller = %d, want %d", info.ControllerID, want)
		}
		for _, broker := range info.Brokers {
			if broker.Controller != (broker.ID == want) {
				t.Fatalf("unexpected controller flag: %#v", info.Brokers)
			}
		}
	}

	assertController(3)
	admin.controllerID = 1
	assertController(1)
}

func TestClusterInfoOverview(t *testing.T) {
	info := ClusterInfo{
		ClusterName:  "Local",
		ControllerID: 1,
		Brokers:      []Broker{{ID: 1}},
		Topics: []TopicSummary{
			{Name: "orders", PartitionCount: 3},
			{Name: "payments", PartitionCount: 2},
		},
		Groups: []ConsumerGroupSummary{{GroupID: "orders-ui"}},
	}

	overview := info.Overview()
	if overview.BrokerCount != 1 || overview.TopicCount != 2 || overview.PartitionCount != 5 || overview.GroupCount != 1 {
		t.Fatalf("unexpected overview: %#v", overview)
	}
}

func TestServiceTestConnectionRejectsInvalidConfig(t *testing.T) {
	service := NewService(fakeFactory{})

	_, err := service.TestConnection(context.Background(), ClusterConfig{Name: "Local"})
	if err == nil {
		t.Fatal("expected invalid config error")
	}
}

func TestServiceTestConnectionPropagatesAdminError(t *testing.T) {
	service := NewService(fakeFactory{err: errors.New("dial failed")})

	_, err := service.TestConnection(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err == nil {
		t.Fatal("expected admin error")
	}
}

func TestServiceDescribeTopics(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			topicDetails: []TopicDetail{{
				Name: "orders",
				Partitions: []PartitionDetail{{
					ID: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Oldest: 0, Newest: 42,
				}},
				ConfigEntries: []TopicConfig{{
					Name:  "cleanup.policy",
					Value: "compact",
				}},
			}},
		},
	})

	topics, err := service.DescribeTopics(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	}, []string{"orders"})
	if err != nil {
		t.Fatalf("describe topics: %v", err)
	}
	if len(topics) != 1 || topics[0].Name != "orders" || len(topics[0].Partitions) != 1 || len(topics[0].ConfigEntries) != 1 {
		t.Fatalf("unexpected topic details: %#v", topics)
	}
}

func TestTopicConfigEntriesFromSaramaMasksSensitive(t *testing.T) {
	configs := topicConfigEntriesFromSarama([]sarama.ConfigEntry{
		{Name: "zookeeper.connect", Value: "secret-host", Source: sarama.SourceStaticBroker, Sensitive: true},
		{Name: "cleanup.policy", Value: "compact", Source: sarama.SourceTopic},
	})

	if len(configs) != 2 {
		t.Fatalf("unexpected configs: %#v", configs)
	}
	if configs[0].Name != "cleanup.policy" || configs[0].Value != "compact" {
		t.Fatalf("expected sorted non-sensitive config first, got %#v", configs[0])
	}
	if configs[1].Name != "zookeeper.connect" || configs[1].Value != "<sensitive>" || !configs[1].Sensitive {
		t.Fatalf("sensitive config was not masked: %#v", configs[1])
	}
}

func TestServiceListTopics(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			topics: []TopicSummary{{
				Name:              "orders",
				PartitionCount:    3,
				ReplicationFactor: 1,
				Configs:           map[string]string{"cleanup.policy": "compact"},
			}},
		},
	})

	topics, err := service.ListTopics(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	if len(topics) != 1 || topics[0].Name != "orders" || topics[0].Configs["cleanup.policy"] != "compact" {
		t.Fatalf("unexpected topics: %#v", topics)
	}
}

func TestServiceListBrokers(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			brokers: []Broker{{ID: 1, Addr: "localhost:9092"}},
		},
	})

	brokers, controllerID, err := service.ListBrokers(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list brokers: %v", err)
	}
	if controllerID != 1 || len(brokers) != 1 || brokers[0].Addr != "localhost:9092" {
		t.Fatalf("unexpected brokers: controller=%d brokers=%#v", controllerID, brokers)
	}
}

func TestServiceListBrokersUsesStaleTopologyWhenMetadataIsUnavailable(t *testing.T) {
	service := NewService(fakeFactory{err: errors.New("dial failed")})
	service.brokerTopologyCache.set("local", []Broker{{ID: 1, Addr: "kafka-1:9092", Connected: true}, {ID: 2, Addr: "kafka-2:9092", Connected: true}}, 1)

	brokers, controllerID, err := service.ListBrokers(context.Background(), ClusterConfig{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "dial failed") {
		t.Fatalf("error = %v, want dial failure", err)
	}
	if controllerID != 1 || len(brokers) != 2 {
		t.Fatalf("unexpected cached topology: controller=%d brokers=%#v", controllerID, brokers)
	}
	for _, broker := range brokers {
		if !broker.StatusStale || broker.Connected || !strings.Contains(broker.ConnectionError, "last known topology") {
			t.Fatalf("cached broker is not marked unknown: %#v", broker)
		}
	}
}

func TestServiceProbeBrokersReportsIndividualLiveness(t *testing.T) {
	service := NewService(fakeFactory{probeErrors: map[string]error{"kafka-1:9092": errors.New("connection refused")}})
	brokers := service.ProbeBrokers(context.Background(), ClusterConfig{
		ID: "local", Name: "Local", BootstrapServers: []string{"kafka-1:9092"}, KafkaVersion: "4.0.0", Timeout: time.Second,
	}, []Broker{{ID: 1, Addr: "kafka-1:9092", StatusStale: true}, {ID: 2, Addr: "kafka-2:9092", StatusStale: true}})

	if len(brokers) != 2 || brokers[0].Connected || brokers[0].StatusStale || !strings.Contains(brokers[0].ConnectionError, "connection refused") {
		t.Fatalf("offline probe result = %#v", brokers)
	}
	if !brokers[1].Connected || brokers[1].StatusStale || !brokers[1].LatencyAvailable || brokers[1].ConnectionError != "" {
		t.Fatalf("online probe result = %#v", brokers)
	}
}

func TestSplitBrokerAddress(t *testing.T) {
	host, port := splitBrokerAddress("localhost:9092")
	if host != "localhost" || port != "9092" {
		t.Fatalf("split localhost broker address = %q %q", host, port)
	}

	host, port = splitBrokerAddress("broker.internal")
	if host != "broker.internal" || port != "" {
		t.Fatalf("split host-only broker address = %q %q", host, port)
	}
}

func TestServiceListAPIVersions(t *testing.T) {
	service := NewService(fakeFactory{
		admin: &fakeAdmin{
			apiVersions: []APIVersion{{
				BrokerID:   1,
				BrokerAddr: "localhost:9092",
				APIKey:     18,
				APIName:    "ApiVersions",
				MinVersion: 0,
				MaxVersion: 4,
			}},
		},
	})

	versions, err := service.ListAPIVersions(context.Background(), ClusterConfig{
		Name:             "Local",
		BootstrapServers: []string{"localhost:9092"},
		Timeout:          time.Second,
	})
	if err != nil {
		t.Fatalf("list API versions: %v", err)
	}
	if len(versions) != 1 || versions[0].APIKey != 18 || versions[0].MaxVersion != 4 {
		t.Fatalf("unexpected API versions: %#v", versions)
	}
}
