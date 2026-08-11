package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestProduceMessageEndpointDecodesPayloadAndRedactsAudit(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{produceResult: kafka.ProduceMessageResult{
		Operation: kafka.NewOperationResult("message.produce", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusSucceeded}}),
		Partition: 2, Offset: 42,
	}}
	manager := &fakeReassignmentManager{}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages", strings.NewReader(`{"topic":"orders","key_base64":"c2VjcmV0LWtleQ==","value_base64":"c2VjcmV0LXZhbHVl","headers":[{"key":"trace","value_base64":"c2VjcmV0LWhlYWRlcg=="}]}`))
	request.Header.Set("Idempotency-Key", "produce-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if string(manager.lastProduce.Key) != "secret-key" || string(manager.lastProduce.Value) != "secret-value" || manager.lastProduce.Partition != -1 || manager.lastIdentity.IdempotencyKey != "produce-1" || fakeKafka.lastProduceRequest.Topic != "" {
		t.Fatalf("unexpected durable=%#v direct=%#v identity=%#v", manager.lastProduce, fakeKafka.lastProduceRequest, manager.lastIdentity)
	}
	if len(auditStore.recorded) != 2 {
		t.Fatalf("audit count=%d", len(auditStore.recorded))
	}
	for _, event := range auditStore.recorded {
		if strings.Contains(event.RequestJSON, "secret") || strings.Contains(event.ErrorMessage, "secret") {
			t.Fatalf("payload leaked to audit: %#v", event)
		}
	}
}

func TestProduceMessageBatchEndpointPreservesBoundedInputs(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{produceBatchResult: kafka.ProduceMessageBatchResult{
		Operation: kafka.NewOperationResult("message.produce_batch", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "message", Name: "orders#1"}, Status: kafka.OperationStatusSucceeded}}),
		Messages:  []kafka.ProduceMessageResult{{Partition: 1, Offset: 7}},
	}}
	manager := &fakeReassignmentManager{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages/batch", strings.NewReader(`{"messages":[{"topic":"orders","value_base64":"b25l","partition":1}]}`))
	request.Header.Set("Idempotency-Key", "produce-batch-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || len(manager.lastProduceBatch.Messages) != 1 || manager.lastProduceBatch.Messages[0].Partition != 1 || fakeKafka.lastProduceBatchRequest.Messages != nil {
		t.Fatalf("status=%d body=%s durable=%#v direct=%#v", response.Code, response.Body.String(), manager.lastProduceBatch, fakeKafka.lastProduceBatchRequest)
	}
}

func TestProduceMessageEndpointRejectsInvalidBase64BeforeKafka(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages", strings.NewReader(`{"topic":"orders","value_base64":"not base64"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || fakeKafka.lastProduceRequest.Topic != "" {
		t.Fatalf("status=%d body=%s request=%#v", response.Code, response.Body.String(), fakeKafka.lastProduceRequest)
	}
}

func TestProduceMessageEndpointRejectsReadonlyClusterBeforeKafka(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, ReadOnly: true}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages", strings.NewReader(`{"topic":"orders","value_base64":"b25l"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden || fakeKafka.lastProduceRequest.Topic != "" {
		t.Fatalf("status=%d body=%s request=%#v", response.Code, response.Body.String(), fakeKafka.lastProduceRequest)
	}
}

func TestProduceMessageEndpointEvaluatesBodyTopicScope(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{produceResult: kafka.ProduceMessageResult{Operation: kafka.NewOperationResult("message.produce", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusSucceeded}})}}
	accessStore := &fakeAccessStore{
		roles:       []storage.AccessRole{{ID: "orders-producer", Name: "Orders producer", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}}},
		groups:      []storage.AccessGroup{{ID: "orders-writer", Name: "Orders writer", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "orders-producer", ClusterPatterns: []string{"^local$"}, ResourcePatterns: []string{"^orders.*$"}}}}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "local", PrincipalID: "local-admin", GroupID: "orders-writer"}},
	}
	manager := &fakeReassignmentManager{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Access: accessStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	allowed := httptest.NewRequest(http.MethodPost, "/api/v1/messages", strings.NewReader(`{"topic":"orders-v1","value_base64":"b25l"}`))
	allowed.Header.Set("Idempotency-Key", "produce-scope-1")
	addCSRF(t, mux, allowed)
	allowedResponse := httptest.NewRecorder()
	mux.ServeHTTP(allowedResponse, allowed)
	if allowedResponse.Code != http.StatusOK || manager.lastProduce.Topic != "orders-v1" {
		t.Fatalf("allowed status=%d body=%s request=%#v", allowedResponse.Code, allowedResponse.Body.String(), manager.lastProduce)
	}

	denied := httptest.NewRequest(http.MethodPost, "/api/v1/messages", strings.NewReader(`{"topic":"payments","value_base64":"dHdv"}`))
	addCSRF(t, mux, denied)
	deniedResponse := httptest.NewRecorder()
	mux.ServeHTTP(deniedResponse, denied)
	if deniedResponse.Code != http.StatusForbidden || manager.produceCalls != 1 {
		t.Fatalf("denied status=%d body=%s calls=%d", deniedResponse.Code, deniedResponse.Body.String(), manager.produceCalls)
	}
}
