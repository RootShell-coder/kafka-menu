package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestBootstrapEndpointReturnsWebShellDataWithoutKafkaCall(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{info: kafka.ClusterInfo{
		ClusterName:  "Test Kafka",
		ControllerID: 1,
		Brokers:      []kafka.Broker{{ID: 1}},
		Topics: []kafka.TopicSummary{{
			Name:              "orders",
			PartitionCount:    3,
			ReplicationFactor: 2,
			Configs:           map[string]string{"cleanup.policy": "delete", "retention.ms": "604800000"},
		}},
		Groups: []kafka.ConsumerGroupSummary{{GroupID: "workers"}},
	}}
	New(Options{
		Version: "test",
		Kafka:   fakeKafka,
		Cluster: kafka.ClusterConfig{
			ID:               "test",
			Name:             "Test Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	}).Register(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil)
	response := httptest.NewRecorder()

	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}

	var body BootstrapResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Version != "test" {
		t.Fatalf("version = %q, want test", body.Version)
	}
	if body.APIStrategy.Mode != "grpc-first" {
		t.Fatalf("api mode = %q, want grpc-first", body.APIStrategy.Mode)
	}
	if len(body.Navigation) == 0 {
		t.Fatal("navigation should not be empty")
	}
	usersIndex := -1
	groupsIndex := -1
	rolesIndex := -1
	for index, item := range body.Navigation {
		switch item.Key {
		case "users":
			usersIndex = index
			if item.Group != "System" || item.Label != "Users" {
				t.Fatalf("users navigation item = %#v", item)
			}
		case "groups":
			groupsIndex = index
		case "roles":
			rolesIndex = index
		}
	}
	if usersIndex < 0 || groupsIndex >= 0 || rolesIndex >= 0 {
		t.Fatalf("users must be the only access-management navigation item: users=%d groups=%d roles=%d", usersIndex, groupsIndex, rolesIndex)
	}
	if len(body.Topics) != 0 {
		t.Fatalf("topics length = %d, want bootstrap shell without Kafka topics", len(body.Topics))
	}
	if fakeKafka.testConnectionCalls != 0 || fakeKafka.listTopicsCalls != 0 {
		t.Fatalf("bootstrap should not call Kafka, got test=%d topics=%d", fakeKafka.testConnectionCalls, fakeKafka.listTopicsCalls)
	}
	if body.Metrics[4].Value != "-" {
		t.Fatalf("topic metric = %q, want bootstrap fallback metric", body.Metrics[4].Value)
	}
}
