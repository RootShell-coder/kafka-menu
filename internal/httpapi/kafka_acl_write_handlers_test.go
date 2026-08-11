package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestCreateACLBatchEndpointReturnsTypedTargets(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{aclOperationResult: kafka.NewOperationResult("acl.create_batch", []kafka.TargetResult{
		{Target: kafka.OperationTarget{Type: "acl", Name: "one"}, Status: kafka.OperationStatusSucceeded},
		{Target: kafka.OperationTarget{Type: "acl", Name: "two"}, Status: kafka.OperationStatusSucceeded},
	})}
	manager := &fakeReassignmentManager{}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	body := `{"bindings":[{"resource_type":"Topic","resource_name":"orders","pattern_type":"Literal","principal":"User:reader","host":"*","operation":"Read","permission_type":"Allow"},{"resource_type":"Group","resource_name":"workers","pattern_type":"Literal","principal":"User:reader","host":"*","operation":"Read","permission_type":"Allow"}]}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/acls", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", "acl-create-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || manager.aclMutationCalls != 1 || manager.lastIdentity.IdempotencyKey != "acl-create-1" || len(fakeKafka.lastCreateACLBatchRequest.Bindings) != 0 || len(auditStore.recorded) != 2 {
		t.Fatalf("status=%d body=%s direct=%#v manager=%d audit=%d", response.Code, response.Body.String(), fakeKafka.lastCreateACLBatchRequest, manager.aclMutationCalls, len(auditStore.recorded))
	}
}

func TestACLDeleteRequiresFullSignedPreview(t *testing.T) {
	binding := kafka.ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"}
	previewResult := kafka.DeleteACLResult{Operation: kafka.NewOperationResult("acl.delete", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "acl", Name: "orders"}, Status: kafka.OperationStatusPreviewed}}), Deleted: 1, Matches: []kafka.ACLBinding{binding}}
	applyResult := kafka.DeleteACLResult{Operation: kafka.NewOperationResult("acl.delete", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "acl", Name: "orders"}, Status: kafka.OperationStatusSucceeded}}), Deleted: 1, Matches: []kafka.ACLBinding{binding}}
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{deleteACLResult: previewResult, deleteACLApplyResult: applyResult}
	manager := &fakeReassignmentManager{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}, CSRFSecret: []byte("acl-preview-test-secret")}).Register(mux)

	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/acls/delete-preview", strings.NewReader(`{"binding":{"resource_type":"Topic","resource_name":"orders","pattern_type":"Literal","principal":"User:reader","host":"*","operation":"Read","permission_type":"Allow"}}`))
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	var preview ACLDeleteResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode preview: %v", err)
	}
	if previewResponse.Code != http.StatusOK || preview.PreviewToken == "" || len(preview.Matches) != 1 {
		t.Fatalf("status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}

	applyBody, _ := json.Marshal(ACLDeleteApplyRequest{PreviewToken: preview.PreviewToken, Confirmation: "DELETE 1 ACLS"})
	applyRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/acls", strings.NewReader(string(applyBody)))
	applyRequest.Header.Set("Idempotency-Key", "acl-delete-1")
	addCSRF(t, mux, applyRequest)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusOK || manager.aclMutationCalls != 1 || manager.lastIdentity.IdempotencyKey != "acl-delete-1" || !strings.Contains(applyResponse.Body.String(), `"operation_id":"acl-operation"`) {
		t.Fatalf("status=%d body=%s manager=%d identity=%#v", applyResponse.Code, applyResponse.Body.String(), manager.aclMutationCalls, manager.lastIdentity)
	}
}

func TestACLDeleteRejectsTamperedPreviewToken(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/acls", strings.NewReader(`{"preview_token":"bad.token","confirmation":"DELETE 1 ACLS"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || fakeKafka.lastDeleteACLRequest.Binding.ResourceName != "" {
		t.Fatalf("status=%d body=%s request=%#v", response.Code, response.Body.String(), fakeKafka.lastDeleteACLRequest)
	}
}
