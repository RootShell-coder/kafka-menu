package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestAlterBrokerConfigApplyRequiresDurableIdempotency(t *testing.T) {
	manager := &fakeReassignmentManager{}
	kafkaReader := &fakeKafkaMetadataReader{}
	mux := http.NewServeMux()
	New(Options{
		Kafka: kafkaReader, Audit: &fakeAuditStore{}, ReassignmentOperations: manager,
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	body := `{"broker_ids":[1],"set":{"num.io.threads":"8"},"delete":[],"validate_only":false}`

	missing := httptest.NewRequest(http.MethodPatch, "/api/v1/brokers/configs", strings.NewReader(body))
	addCSRF(t, mux, missing)
	missingResponse := httptest.NewRecorder()
	mux.ServeHTTP(missingResponse, missing)
	if missingResponse.Code != http.StatusBadRequest || manager.brokerConfigCalls != 0 {
		t.Fatalf("missing key status=%d body=%s calls=%d", missingResponse.Code, missingResponse.Body.String(), manager.brokerConfigCalls)
	}

	apply := httptest.NewRequest(http.MethodPatch, "/api/v1/brokers/configs", strings.NewReader(body))
	apply.Header.Set("Idempotency-Key", "broker-config-1")
	addCSRF(t, mux, apply)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, apply)
	var response OperationResponse
	if err := json.Unmarshal(applyResponse.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if applyResponse.Code != http.StatusOK || response.OperationID != "broker-config-operation" || manager.brokerConfigCalls != 1 || manager.lastIdentity.IdempotencyKey != "broker-config-1" {
		t.Fatalf("status=%d body=%s calls=%d identity=%#v", applyResponse.Code, applyResponse.Body.String(), manager.brokerConfigCalls, manager.lastIdentity)
	}
	if kafkaReader.lastAlterBrokerConfigRequest.BrokerIDs != nil {
		t.Fatalf("handler bypassed durable manager: %#v", kafkaReader.lastAlterBrokerConfigRequest)
	}
}
