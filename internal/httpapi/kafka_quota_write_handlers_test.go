package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestAlterQuotaEndpointPreservesTypedIPEntityAndPreview(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{quotaOperationResult: kafka.NewOperationResult("quota.alter", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "client_quota", Name: "ip=10.0.0.1"}, Status: kafka.OperationStatusPreviewed}})}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/quotas", strings.NewReader(`{"entity":[{"type":"ip","match":"exact","name":"10.0.0.1"}],"config_key":"connection_creation_rate","value":10,"remove":false,"validate_only":true}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || len(fakeKafka.lastAlterQuotaRequest.Entity) != 1 || fakeKafka.lastAlterQuotaRequest.Entity[0].Type != "ip" || !fakeKafka.lastAlterQuotaRequest.ValidateOnly || len(auditStore.recorded) != 2 {
		t.Fatalf("status=%d body=%s request=%#v audit=%d", response.Code, response.Body.String(), fakeKafka.lastAlterQuotaRequest, len(auditStore.recorded))
	}
}

func TestAlterQuotaEndpointRejectsReadonlyBeforeKafka(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, ReadOnly: true}}).Register(mux)
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/quotas", strings.NewReader(`{"entity":[{"type":"user","match":"default"}],"config_key":"producer_byte_rate","value":10,"validate_only":true}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden || len(fakeKafka.lastAlterQuotaRequest.Entity) != 0 {
		t.Fatalf("status=%d body=%s request=%#v", response.Code, response.Body.String(), fakeKafka.lastAlterQuotaRequest)
	}
}

func TestAlterQuotaApplyRequiresIdempotencyAndDurableManager(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	body := `{"entity":[{"type":"user","match":"default"}],"config_key":"producer_byte_rate","value":1024,"remove":false,"validate_only":false}`

	missing := httptest.NewRequest(http.MethodPatch, "/api/v1/quotas", strings.NewReader(body))
	addCSRF(t, mux, missing)
	missingResponse := httptest.NewRecorder()
	mux.ServeHTTP(missingResponse, missing)
	if missingResponse.Code != http.StatusBadRequest || manager.quotaMutationCalls != 0 {
		t.Fatalf("missing status=%d body=%s calls=%d", missingResponse.Code, missingResponse.Body.String(), manager.quotaMutationCalls)
	}

	apply := httptest.NewRequest(http.MethodPatch, "/api/v1/quotas", strings.NewReader(body))
	apply.Header.Set("Idempotency-Key", "quota-alter-1")
	addCSRF(t, mux, apply)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, apply)
	if applyResponse.Code != http.StatusOK || manager.quotaMutationCalls != 1 || manager.lastIdentity.IdempotencyKey != "quota-alter-1" || !strings.Contains(applyResponse.Body.String(), `"operation_id":"quota-operation"`) {
		t.Fatalf("apply status=%d body=%s calls=%d identity=%#v", applyResponse.Code, applyResponse.Body.String(), manager.quotaMutationCalls, manager.lastIdentity)
	}
}
