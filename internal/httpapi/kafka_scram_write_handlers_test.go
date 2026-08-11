package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestUpsertSCRAMEndpointDoesNotAuditOrEchoPassword(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{scramOperationResult: kafka.NewOperationResult("scram.upsert", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "scram_credential", Name: "app:SCRAM-SHA-512"}, Status: kafka.OperationStatusSucceeded}})}
	manager := &fakeReassignmentManager{}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/scram", strings.NewReader(`{"user":"app","mechanism":"SCRAM-SHA-512","iterations":4096,"password_base64":"c2VjcmV0LXZhbHVl"}`))
	request.Header.Set("Idempotency-Key", "scram-upsert-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || manager.scramMutationCalls != 1 || manager.lastIdentity.IdempotencyKey != "scram-upsert-1" || len(fakeKafka.lastUpsertSCRAMRequest.Password) != 0 || len(auditStore.recorded) != 2 {
		t.Fatalf("status=%d body=%s direct=%#v manager=%d audit=%d", response.Code, response.Body.String(), fakeKafka.lastUpsertSCRAMRequest, manager.scramMutationCalls, len(auditStore.recorded))
	}
	if strings.Contains(response.Body.String(), "secret") {
		t.Fatal("password leaked to response")
	}
	for _, event := range auditStore.recorded {
		if strings.Contains(event.RequestJSON, "secret") || strings.Contains(event.RequestJSON, "c2VjcmV0") {
			t.Fatalf("password leaked to audit: %#v", event)
		}
	}
}

func TestDeleteSCRAMEndpointRequiresExactConfirmation(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{scramOperationResult: kafka.NewOperationResult("scram.delete", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "scram_credential", Name: "app:SCRAM-SHA-512"}, Status: kafka.OperationStatusSucceeded}})}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/scram", strings.NewReader(`{"user":"app","mechanism":"SCRAM-SHA-512","confirmation":"wrong"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || fakeKafka.lastDeleteSCRAMRequest.User != "" {
		t.Fatalf("status=%d body=%s request=%#v", response.Code, response.Body.String(), fakeKafka.lastDeleteSCRAMRequest)
	}
}

func TestDeleteSCRAMEndpointUsesDurableOperation(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/scram", strings.NewReader(`{"user":"app","mechanism":"SCRAM-SHA-512","confirmation":"app:SCRAM-SHA-512"}`))
	request.Header.Set("Idempotency-Key", "scram-delete-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || manager.scramMutationCalls != 1 || !strings.Contains(response.Body.String(), `"operation_id":"scram-operation"`) {
		t.Fatalf("status=%d body=%s calls=%d", response.Code, response.Body.String(), manager.scramMutationCalls)
	}
}
