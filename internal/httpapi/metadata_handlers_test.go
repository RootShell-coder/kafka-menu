package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestOverviewEndpointReturnsKafkaMetrics(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Version: "test",
		Kafka: &fakeKafkaMetadataReader{info: kafka.ClusterInfo{
			ClusterName:  "Test Kafka",
			ControllerID: 1,
			Brokers:      []kafka.Broker{{ID: 1}},
			Topics: []kafka.TopicSummary{{
				Name:              "orders",
				PartitionCount:    3,
				ReplicationFactor: 2,
			}},
			Groups: []kafka.ConsumerGroupSummary{{GroupID: "workers"}},
		}},
		Cluster: kafka.ClusterConfig{
			ID:               "test",
			Name:             "Test Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	}).Register(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	response := httptest.NewRecorder()

	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}

	var body OverviewResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.ErrorMessage != "" {
		t.Fatalf("error message = %q, want empty", body.ErrorMessage)
	}
	if body.Metrics[4].Value != "1" {
		t.Fatalf("topic metric = %q, want 1", body.Metrics[4].Value)
	}
}

func TestTopicsFieldMaskOmitsUnrequestedFields(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{topics: []kafka.TopicSummary{{Name: "orders", PartitionCount: 3, ReplicationFactor: 2}}}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/topics?fields=name", nil))
	var body map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	rows := body["topics"].([]any)
	row := rows[0].(map[string]any)
	if row["name"] != "orders" || len(row) != 1 {
		t.Fatalf("field mask was not applied: %#v", row)
	}
}

func TestTopicsListTimeoutCancelsKafkaRequest(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{topicsWait: true}}).Register(mux)
	started := time.Now()
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/topics?timeout_ms=100", nil))
	if time.Since(started) > 500*time.Millisecond {
		t.Fatalf("request timeout was not bounded: %v", time.Since(started))
	}
	var body TopicsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.ErrorMessage == "" {
		t.Fatalf("expected timeout error: %#v", body)
	}
}

func TestOverviewEndpointReturnsErrorStateWhenKafkaFails(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Version: "test",
		Kafka:   &fakeKafkaMetadataReader{err: fmt.Errorf("metadata unavailable")},
		Cluster: kafka.ClusterConfig{
			ID:               "test",
			Name:             "Test Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	}).Register(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	response := httptest.NewRecorder()

	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}

	var body OverviewResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.ErrorMessage == "" {
		t.Fatal("error message should be present")
	}
	if body.Metrics[2].Value != "-" {
		t.Fatalf("controller metric = %q, want unavailable marker", body.Metrics[2].Value)
	}
}

func TestTopicsEndpointReturnsTopicRows(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Version: "test",
		Kafka: &fakeKafkaMetadataReader{topics: []kafka.TopicSummary{{
			Name:              "__consumer_offsets",
			PartitionCount:    50,
			ReplicationFactor: 3,
			Configs:           map[string]string{"cleanup.policy": "compact"},
		}}},
		Cluster: kafka.ClusterConfig{
			ID:               "test",
			Name:             "Test Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	}).Register(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/topics", nil)
	response := httptest.NewRecorder()

	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}

	var body TopicsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 {
		t.Fatalf("total = %d, want 1", body.Total)
	}
	if len(body.Topics) != 1 || body.Topics[0].Name != "__consumer_offsets" {
		t.Fatalf("unexpected topics: %#v", body.Topics)
	}
	if !body.Topics[0].Internal {
		t.Fatal("internal topic should be marked internal")
	}
}

func TestTopicsEndpointFiltersSortsAndPages(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{topics: []kafka.TopicSummary{
		{Name: "orders-a", PartitionCount: 2},
		{Name: "payments", PartitionCount: 9},
		{Name: "orders-b", PartitionCount: 5},
	}}}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/topics?filter=orders&sort=partitions&order=desc&page_size=1", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var page TopicsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 2 || len(page.Topics) != 1 || page.Topics[0].Name != "orders-b" || page.NextPageToken == "" {
		t.Fatalf("page=%#v", page)
	}
}
