package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestTopicMutationEndpointsForwardPreviewAndRedactConfigValues(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{topicOperationResult: kafka.NewOperationResult("topic.operation", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusPreviewed}})}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	create := httptest.NewRequest(http.MethodPost, "/api/v1/topics", strings.NewReader(`{"name":"orders","partitions":3,"replication_factor":2,"configs":{"cleanup.policy":"secret-config-value"},"validate_only":true}`))
	addCSRF(t, mux, create)
	createResponse := httptest.NewRecorder()
	mux.ServeHTTP(createResponse, create)
	if createResponse.Code != http.StatusOK || !fakeKafka.lastCreateTopicRequest.ValidateOnly || fakeKafka.lastCreateTopicRequest.ReplicationFactor != 2 {
		t.Fatalf("create status=%d body=%s request=%#v", createResponse.Code, createResponse.Body.String(), fakeKafka.lastCreateTopicRequest)
	}

	partitions := httptest.NewRequest(http.MethodPost, "/api/v1/topics/orders/partitions", strings.NewReader(`{"total_partitions":6,"validate_only":true}`))
	addCSRF(t, mux, partitions)
	partitionsResponse := httptest.NewRecorder()
	mux.ServeHTTP(partitionsResponse, partitions)
	if partitionsResponse.Code != http.StatusOK || fakeKafka.lastCreatePartitionsRequest.TotalPartitions != 6 || !fakeKafka.lastCreatePartitionsRequest.ValidateOnly {
		t.Fatalf("partitions status=%d request=%#v", partitionsResponse.Code, fakeKafka.lastCreatePartitionsRequest)
	}

	configs := httptest.NewRequest(http.MethodPatch, "/api/v1/topics/orders/configs", strings.NewReader(`{"set":{"retention.ms":"another-secret-value"},"delete":["cleanup.policy"],"validate_only":true}`))
	addCSRF(t, mux, configs)
	configsResponse := httptest.NewRecorder()
	mux.ServeHTTP(configsResponse, configs)
	if configsResponse.Code != http.StatusOK || fakeKafka.lastAlterTopicConfigsRequest.Configs["retention.ms"] != "another-secret-value" {
		t.Fatalf("configs status=%d request=%#v", configsResponse.Code, fakeKafka.lastAlterTopicConfigsRequest)
	}
	for _, event := range auditStore.recorded {
		if strings.Contains(event.RequestJSON, "secret") {
			t.Fatalf("config value leaked to audit: %#v", event)
		}
	}
}

func TestDeleteTopicEndpointRequiresExactConfirmation(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{topicOperationResult: kafka.NewOperationResult("topic.delete", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusSucceeded}})}
	manager := &fakeReassignmentManager{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	denied := httptest.NewRequest(http.MethodDelete, "/api/v1/topics/orders", strings.NewReader(`{"confirm_topic":"wrong"}`))
	addCSRF(t, mux, denied)
	deniedResponse := httptest.NewRecorder()
	mux.ServeHTTP(deniedResponse, denied)
	if deniedResponse.Code != http.StatusBadRequest || fakeKafka.lastDeleteTopicRequest.Name != "" {
		t.Fatalf("denied status=%d request=%#v", deniedResponse.Code, fakeKafka.lastDeleteTopicRequest)
	}

	allowed := httptest.NewRequest(http.MethodDelete, "/api/v1/topics/orders", strings.NewReader(`{"confirm_topic":"orders"}`))
	allowed.Header.Set("Idempotency-Key", "topic-delete-1")
	addCSRF(t, mux, allowed)
	allowedResponse := httptest.NewRecorder()
	mux.ServeHTTP(allowedResponse, allowed)
	if allowedResponse.Code != http.StatusOK || manager.topicMutationCalls != 1 || manager.lastIdentity.IdempotencyKey != "topic-delete-1" || fakeKafka.lastDeleteTopicRequest.Name != "" {
		t.Fatalf("allowed status=%d body=%s manager=%d identity=%#v direct=%#v", allowedResponse.Code, allowedResponse.Body.String(), manager.topicMutationCalls, manager.lastIdentity, fakeKafka.lastDeleteTopicRequest)
	}
}

func TestTopicApplyRequiresIdempotencyAndReturnsOperationID(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	body := `{"name":"orders","partitions":3,"replication_factor":2,"configs":{},"validate_only":false}`

	missing := httptest.NewRequest(http.MethodPost, "/api/v1/topics", strings.NewReader(body))
	addCSRF(t, mux, missing)
	missingResponse := httptest.NewRecorder()
	mux.ServeHTTP(missingResponse, missing)
	if missingResponse.Code != http.StatusBadRequest || manager.topicMutationCalls != 0 {
		t.Fatalf("missing status=%d body=%s calls=%d", missingResponse.Code, missingResponse.Body.String(), manager.topicMutationCalls)
	}

	apply := httptest.NewRequest(http.MethodPost, "/api/v1/topics", strings.NewReader(body))
	apply.Header.Set("Idempotency-Key", "topic-create-1")
	addCSRF(t, mux, apply)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, apply)
	if applyResponse.Code != http.StatusOK || manager.topicMutationCalls != 1 || !strings.Contains(applyResponse.Body.String(), `"operation_id":"topic-operation"`) {
		t.Fatalf("apply status=%d body=%s calls=%d", applyResponse.Code, applyResponse.Body.String(), manager.topicMutationCalls)
	}
}
