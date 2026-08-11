package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestDeleteRecordsRequiresSignedPreviewBeforeApply(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{deleteRecordsResult: deleteRecordsResult(kafka.OperationStatusPreviewed)}
	manager := &fakeReassignmentManager{}
	auditStore := &fakeAuditStore{}
	New(Options{Kafka: fakeKafka, Audit: auditStore, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}, CSRFSecret: []byte("delete-records-test-secret")}).Register(mux)

	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/messages/delete-records/preview", strings.NewReader(`{"topic":"orders","partitions":[{"partition":0,"before_offset":42}]}`))
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview DeleteRecordsResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &preview); err != nil {
		t.Fatalf("decode preview: %v", err)
	}
	if preview.PreviewToken == "" || preview.Partitions[0].CurrentOldest != 10 || preview.Partitions[0].LogEnd != 100 || !fakeKafka.lastDeleteRecordsRequest.PreviewOnly {
		t.Fatalf("unexpected preview=%#v request=%#v", preview, fakeKafka.lastDeleteRecordsRequest)
	}

	fakeKafka.deleteRecordsResult = deleteRecordsResult(kafka.OperationStatusSubmitted)
	applyBody, _ := json.Marshal(DeleteRecordsApplyRequest{PreviewToken: preview.PreviewToken, ConfirmTopic: "orders"})
	applyRequest := httptest.NewRequest(http.MethodPost, "/api/v1/messages/delete-records/apply", strings.NewReader(string(applyBody)))
	applyRequest.Header.Set("Idempotency-Key", "delete-records-1")
	addCSRF(t, mux, applyRequest)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusOK || fakeKafka.deleteRecordsCalls != 1 || manager.deleteRecordsCalls != 1 || manager.lastIdentity.IdempotencyKey != "delete-records-1" || !strings.Contains(applyResponse.Body.String(), `"operation_id":"delete-records-operation"`) {
		t.Fatalf("apply status=%d body=%s direct=%d manager=%d identity=%#v", applyResponse.Code, applyResponse.Body.String(), fakeKafka.deleteRecordsCalls, manager.deleteRecordsCalls, manager.lastIdentity)
	}
	if len(auditStore.recorded) != 4 {
		t.Fatalf("audit count=%d", len(auditStore.recorded))
	}
}

func TestDeleteRecordsRejectsTamperedPreviewTokenBeforeKafka(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}, CSRFSecret: []byte("delete-records-test-secret")}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages/delete-records/apply", strings.NewReader(`{"preview_token":"tampered.token","confirm_topic":"orders"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || fakeKafka.deleteRecordsCalls != 0 {
		t.Fatalf("status=%d body=%s calls=%d", response.Code, response.Body.String(), fakeKafka.deleteRecordsCalls)
	}
}

func TestDeleteRecordsRejectsReadonlyClusterBeforePreview(t *testing.T) {
	mux := http.NewServeMux()
	fakeKafka := &fakeKafkaMetadataReader{}
	New(Options{Kafka: fakeKafka, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}, ReadOnly: true}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/messages/delete-records/preview", strings.NewReader(`{"topic":"orders","partitions":[{"partition":0,"before_offset":42}]}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden || fakeKafka.deleteRecordsCalls != 0 {
		t.Fatalf("status=%d body=%s calls=%d", response.Code, response.Body.String(), fakeKafka.deleteRecordsCalls)
	}
}

func deleteRecordsResult(status kafka.OperationStatus) kafka.DeleteRecordsResult {
	return kafka.DeleteRecordsResult{
		Operation: kafka.NewOperationResult("topic.delete_records", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition_records", Topic: "orders", Partition: 0, HasPartition: true}, Status: status}}),
		Topic:     "orders", PreviewOnly: status == kafka.OperationStatusPreviewed,
		Partitions: []kafka.DeleteRecordsPartitionResult{{Partition: 0, CurrentOldest: 10, LogEnd: 100, BeforeOffset: 42}},
	}
}
