package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func TestConsumerOffsetResetPreviewAndApply(t *testing.T) {
	previewResult := kafka.ResetConsumerGroupOffsetsResult{GroupID: "workers", Mode: kafka.OffsetResetLatest, PreviewOnly: true, Offsets: []kafka.ConsumerGroupOffsetReset{{GroupID: "workers", Topic: "orders", Partition: 0, Current: 4, LogEnd: 10, NewOffset: 10}}}
	reader := &fakeKafkaMetadataReader{offsetResetResult: previewResult}
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: reader, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	preview := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-reset/preview", strings.NewReader(`{"topic":"orders","partitions":[0],"mode":"latest"}`))
	addCSRF(t, mux, preview)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, preview)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var body ConsumerOffsetResetPreviewResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &body); err != nil || body.PreviewToken == "" || body.Confirmation != "RESET workers 1 OFFSETS" {
		t.Fatalf("body=%s err=%v", previewResponse.Body.String(), err)
	}
	apply := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-reset/apply", strings.NewReader(`{"preview_token":"`+body.PreviewToken+`","confirmation":"`+body.Confirmation+`"}`))
	apply.Header.Set("Idempotency-Key", "reset-001")
	addCSRF(t, mux, apply)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, apply)
	if applyResponse.Code != http.StatusOK || manager.consumerCalls != 1 || manager.lastIdentity.IdempotencyKey != "reset-001" {
		t.Fatalf("apply status=%d body=%s calls=%d", applyResponse.Code, applyResponse.Body.String(), manager.consumerCalls)
	}
}

func TestConsumerOffsetResetPreviewPreservesUnsupportedByCluster(t *testing.T) {
	reader := &fakeKafkaMetadataReader{offsetsErr: &kafka.OperationError{Code: kafka.ErrorCodeUnsupportedByCluster, Operation: "consumer_group.offset_reset", Err: errors.New("offset reset requires a newer Kafka version")}}
	mux := http.NewServeMux()
	New(Options{Kafka: reader, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-reset/preview", strings.NewReader(`{"topic":"orders","partitions":[0],"mode":"latest"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), `"code":"unsupported_by_cluster"`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestConsumerOffsetDeleteRequiresSignedPreview(t *testing.T) {
	reader := &fakeKafkaMetadataReader{offsets: []kafka.GroupOffsetSummary{{GroupID: "workers", Topic: "orders", Partition: 2, Current: 17, LogEnd: 25, Lag: 8}}}
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: reader, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-delete/preview", strings.NewReader(`{"topic":"orders","partition":2}`))
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview ConsumerOffsetDeletePreviewResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &preview); err != nil || preview.PreviewToken == "" || preview.Current != 17 || preview.Lag != 8 {
		t.Fatalf("preview=%+v error=%v", preview, err)
	}

	applyRequest := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-delete/apply", strings.NewReader(`{"preview_token":"`+preview.PreviewToken+`","confirmation":"`+preview.Confirmation+`"}`))
	applyRequest.Header.Set("Idempotency-Key", "offset-delete-preview-1")
	addCSRF(t, mux, applyRequest)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusOK || manager.consumerCalls != 1 || manager.lastIdentity.IdempotencyKey != "offset-delete-preview-1" {
		t.Fatalf("apply status=%d body=%s calls=%d", applyResponse.Code, applyResponse.Body.String(), manager.consumerCalls)
	}
}

func TestConsumerOffsetDeletePreviewRejectsMissingOffset(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/consumer-groups/workers/offset-delete/preview", strings.NewReader(`{"topic":"orders","partition":2}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusNotFound || !strings.Contains(response.Body.String(), "offset_not_found") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestConsumerGroupDeleteRequiresExactConfirmation(t *testing.T) {
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: &fakeKafkaMetadataReader{}, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/consumer-groups/workers", strings.NewReader(`{"confirmation":"DELETE GROUP workers"}`))
	request.Header.Set("Idempotency-Key", "delete-1")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || manager.consumerCalls != 1 {
		t.Fatalf("status=%d body=%s calls=%d", response.Code, response.Body.String(), manager.consumerCalls)
	}
}
