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

func TestClusterFeaturePreviewAndApplyRequireSignedPreviewConfirmationAndIdempotency(t *testing.T) {
	plan := kafka.ClusterFeatureUpdatePlan{Epoch: 7, Updates: []kafka.ClusterFeaturePlannedUpdate{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, CurrentFinalized: 3, TargetLevel: 4}}}
	reader := &fakeKafkaMetadataReader{clusterFeaturePlan: plan}
	manager := &fakeReassignmentManager{}
	mux := http.NewServeMux()
	New(Options{Kafka: reader, Audit: &fakeAuditStore{}, ReassignmentOperations: manager, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	preview := httptest.NewRequest(http.MethodPost, "/api/v1/cluster-features/preview", strings.NewReader(`{"updates":[{"name":"metadata.version","target_level":4}]}`))
	addCSRF(t, mux, preview)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, preview)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var body ClusterFeatureUpdatePreviewResponse
	if err := json.Unmarshal(previewResponse.Body.Bytes(), &body); err != nil || body.PreviewToken == "" || body.Confirmation != "UPDATE FEATURES epoch=7 metadata.version=4" {
		t.Fatalf("body=%s err=%v", previewResponse.Body.String(), err)
	}

	apply := httptest.NewRequest(http.MethodPost, "/api/v1/cluster-features/apply", strings.NewReader(`{"preview_token":"`+body.PreviewToken+`","confirmation":"`+body.Confirmation+`"}`))
	apply.Header.Set("Idempotency-Key", "features-1")
	addCSRF(t, mux, apply)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, apply)
	if applyResponse.Code != http.StatusOK || manager.featureCalls != 1 || manager.lastIdentity.IdempotencyKey != "features-1" {
		t.Fatalf("apply status=%d body=%s calls=%d", applyResponse.Code, applyResponse.Body.String(), manager.featureCalls)
	}
}

func TestClusterFeaturePreviewPreservesTypedTimeout(t *testing.T) {
	reader := &fakeKafkaMetadataReader{err: &kafka.OperationError{Code: kafka.ErrorCodeTimeout, Operation: "cluster.update_features.preview", Retriable: true, Err: errors.New("Kafka request timed out")}}
	mux := http.NewServeMux()
	New(Options{Kafka: reader, Audit: &fakeAuditStore{}, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/cluster-features/preview", strings.NewReader(`{"updates":[{"name":"metadata.version","target_level":4}]}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusGatewayTimeout || !strings.Contains(response.Body.String(), `"code":"timeout"`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}
