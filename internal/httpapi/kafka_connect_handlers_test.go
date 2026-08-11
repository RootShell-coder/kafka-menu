package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeKafkaConnect struct {
	kafkaconnect.Service
	validation                 kafkaconnect.Validation
	workerInfo                 kafkaconnect.WorkerInfo
	connectorSnapshot          kafkaconnect.ConnectorSnapshot
	plugins                    []kafkaconnect.Plugin
	currentConfig              map[string]string
	topics                     []string
	updatedConfig              map[string]string
	validateCalls, createCalls int
	updateCalls                int
}

func (f *fakeKafkaConnect) ConnectorTopics(context.Context, kafkaconnect.Config, string) ([]string, error) {
	return append([]string(nil), f.topics...), nil
}

func (f *fakeKafkaConnect) ListConnectors(context.Context, kafkaconnect.Config) (kafkaconnect.ConnectorSnapshot, error) {
	return f.connectorSnapshot, nil
}

func (f *fakeKafkaConnect) ListPlugins(context.Context, kafkaconnect.Config) ([]kafkaconnect.Plugin, error) {
	return f.plugins, nil
}

func (f *fakeKafkaConnect) WorkerInfo(context.Context, kafkaconnect.Config) (kafkaconnect.WorkerInfo, error) {
	return f.workerInfo, nil
}

func (f *fakeKafkaConnect) ValidateConfig(context.Context, kafkaconnect.Config, string, map[string]string) (kafkaconnect.Validation, error) {
	f.validateCalls++
	return f.validation, nil
}

func (f *fakeKafkaConnect) CreateConnector(context.Context, kafkaconnect.Config, string, map[string]string) error {
	f.createCalls++
	return nil
}

func (f *fakeKafkaConnect) GetConnectorConfig(context.Context, kafkaconnect.Config, string) (map[string]string, error) {
	result := make(map[string]string, len(f.currentConfig))
	for key, value := range f.currentConfig {
		result[key] = value
	}
	return result, nil
}

func (f *fakeKafkaConnect) UpdateConnector(_ context.Context, _ kafkaconnect.Config, _ string, config map[string]string) error {
	f.updateCalls++
	f.updatedConfig = make(map[string]string, len(config))
	for key, value := range config {
		f.updatedConfig[key] = value
	}
	f.currentConfig = f.updatedConfig
	return nil
}

func TestKafkaConnectMutationRoutesUseGranularCapabilities(t *testing.T) {
	tests := []struct {
		method, path string
		want         access.Capability
	}{
		{http.MethodPost, "/api/v1/kafka-connect/connectors", access.CapabilityKafkaConnectCreate},
		{http.MethodPut, "/api/v1/kafka-connect/connectors/orders/config", access.CapabilityKafkaConnectUpdate},
		{http.MethodPost, "/api/v1/kafka-connect/connectors/orders/config/preview", access.CapabilityKafkaConnectUpdate},
		{http.MethodPut, "/api/v1/kafka-connect/connectors/orders/validate", access.CapabilityKafkaConnectUpdate},
		{http.MethodDelete, "/api/v1/kafka-connect/connectors/orders", access.CapabilityKafkaConnectDelete},
		{http.MethodPost, "/api/v1/kafka-connect/connectors/orders/actions", access.CapabilityKafkaConnectControlState},
		{http.MethodPost, "/api/v1/kafka-connect/connectors/orders/tasks/0/restart", access.CapabilityKafkaConnectControlState},
	}
	for _, test := range tests {
		request := httptest.NewRequest(test.method, test.path, nil)
		if got := kafkaConnectMutationRouteCapability(request); got != test.want {
			t.Errorf("%s %s capability = %s, want %s", test.method, test.path, got, test.want)
		}
	}
}

func TestKafkaConnectReadRoutesSeparateClusterAndConnectorMetadata(t *testing.T) {
	tests := []struct {
		path string
		want access.Capability
	}{
		{"/api/v1/kafka-connect/plugins", access.CapabilityKafkaConnectClusterRead},
		{"/api/v1/kafka-connect/worker", access.CapabilityKafkaConnectClusterRead},
		{"/api/v1/kafka-connect/connectors", access.CapabilityKafkaConnectRead},
		{"/api/v1/kafka-connect/connectors/orders", access.CapabilityKafkaConnectRead},
	}
	for _, test := range tests {
		request := httptest.NewRequest(http.MethodGet, test.path, nil)
		got, ok := routeAccessRequest(request, "local", false)
		if !ok || got.Capability != test.want {
			t.Errorf("GET %s capability = %s, %v; want %s", test.path, got.Capability, ok, test.want)
		}
	}
}

func TestKafkaConnectConnectorTopicsReturnsSafeNames(t *testing.T) {
	server := New(Options{KafkaConnect: &fakeKafkaConnect{topics: []string{"orders.created", "orders.retry"}}, KafkaConnectURL: "http://connect:8083"})
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kafka-connect/connectors/orders/topics", nil)
	response := httptest.NewRecorder()
	server.handleKafkaConnector(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"topics":["orders.created","orders.retry"]`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestKafkaConnectResponsesExposeSelectedEndpointOwnershipAndWorkerCapabilities(t *testing.T) {
	connect := &fakeKafkaConnect{
		workerInfo:        kafkaconnect.WorkerInfo{Version: "4.0.0", Commit: "abc", KafkaClusterID: "connect-cluster"},
		connectorSnapshot: kafkaconnect.ConnectorSnapshot{Connectors: []kafkaconnect.Connector{{Name: "orders", State: "RUNNING"}}, Total: 1},
	}
	endpoint := storage.PlatformEndpoint{ID: "connect-east", Name: "Connect East", URL: "http://connect:8083", Kind: storage.PlatformKafkaConnect}
	server := New(Options{KafkaConnect: connect, KafkaConnectURL: endpoint.URL})
	active := activeClusterConfig{KafkaConnectURL: endpoint.URL, ConnectEndpoint: endpoint}

	for _, test := range []struct {
		path, contains string
	}{
		{"/api/v1/kafka-connect/connectors?page_size=25", `"endpoint_name":"Connect East"`},
		{"/api/v1/kafka-connect/worker", `"connector_offsets":"supported"`},
	} {
		request := httptest.NewRequest(http.MethodGet, test.path, nil)
		request = request.WithContext(activeClusterContext(request.Context(), active))
		response := httptest.NewRecorder()
		if strings.Contains(test.path, "connectors") {
			server.handleKafkaConnectors(response, request)
		} else {
			server.handleKafkaConnectWorker(response, request)
		}
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), test.contains) || !strings.Contains(response.Body.String(), `"endpoint_id":"connect-east"`) {
			t.Fatalf("GET %s status=%d body=%s", test.path, response.Code, response.Body.String())
		}
	}
}

type connectOperationStore struct {
	mu      sync.Mutex
	records map[string]storage.OperationRecord
}

func (s *connectOperationStore) ListOperations(context.Context, string, string, string, int) ([]storage.OperationRecord, error) {
	return nil, nil
}
func (s *connectOperationStore) ListOperationsPage(context.Context, storage.OperationListRequest) (storage.OperationPage, error) {
	return storage.OperationPage{}, nil
}
func (s *connectOperationStore) CreateOperation(_ context.Context, record storage.OperationRecord) (storage.OperationRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records == nil {
		s.records = map[string]storage.OperationRecord{}
	}
	key := record.PrincipalSource + "|" + record.PrincipalID + "|" + record.ClusterID + "|" + record.Operation + "|" + record.IdempotencyKey
	if existing, ok := s.records[key]; ok {
		return existing, false, nil
	}
	record.Status = storage.OperationRequested
	record.UpdatedAt = time.Now().UTC()
	s.records[key] = record
	return record, true, nil
}
func (s *connectOperationStore) UpdateOperation(_ context.Context, id string, status storage.OperationStatus, result, message string) (storage.OperationRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, record := range s.records {
		if record.ID == id {
			record.Status, record.ResultJSON, record.ErrorMessage, record.UpdatedAt = status, result, message, time.Now().UTC()
			s.records[key] = record
			return record, nil
		}
	}
	return storage.OperationRecord{}, storage.ErrNotFound
}

func TestKafkaConnectValidationRejectsIncompleteRequest(t *testing.T) {
	mux := http.NewServeMux()
	fake := &fakeKafkaConnect{}
	New(Options{KafkaConnect: fake, KafkaConnectURL: "http://connect:8083", CSRFSecret: []byte("connect-validation-test")}).Register(mux)
	request := httptest.NewRequest(http.MethodPut, "/api/v1/kafka-connect/connectors/draft/validate", bytes.NewBufferString(`{"config":{"tasks.max":"1"}}`))
	request.Header.Set("Content-Type", "application/json")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest || fake.validateCalls != 0 {
		t.Fatalf("status=%d calls=%d body=%s", response.Code, fake.validateCalls, response.Body.String())
	}
}

func TestKafkaConnectValidationReturnsSanitizedResult(t *testing.T) {
	mux := http.NewServeMux()
	fake := &fakeKafkaConnect{validation: kafkaconnect.Validation{Name: "demo", Errors: map[string][]string{}, Definitions: []kafkaconnect.ConfigDefinition{{Name: "topic", Type: "STRING", Required: true, Importance: "HIGH", DisplayName: "Topic"}}}}
	New(Options{KafkaConnect: fake, KafkaConnectURL: "http://connect:8083", CSRFSecret: []byte("connect-validation-test")}).Register(mux)
	request := httptest.NewRequest(http.MethodPut, "/api/v1/kafka-connect/connectors/draft/validate", bytes.NewBufferString(`{"plugin_class":"demo","config":{"connector.class":"demo","password":"secret-value"}}`))
	request.Header.Set("Content-Type", "application/json")
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK || fake.validateCalls != 1 {
		t.Fatalf("status=%d calls=%d body=%s", response.Code, fake.validateCalls, response.Body.String())
	}
	if bytes.Contains(response.Body.Bytes(), []byte("secret-value")) {
		t.Fatal("connector secret escaped in validation response")
	}
	if !bytes.Contains(response.Body.Bytes(), []byte(`"definitions":[{"name":"topic","type":"STRING","required":true`)) {
		t.Fatalf("connector field definitions are missing: %s", response.Body.String())
	}
}

func TestKafkaConnectCreateIsAuditedAndIdempotent(t *testing.T) {
	mux := http.NewServeMux()
	connect := &fakeKafkaConnect{}
	operations := &connectOperationStore{}
	audits := &fakeAuditStore{}
	New(Options{KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", Operations: operations, Audit: audits, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}}, CSRFSecret: []byte("connect-create-test")}).Register(mux)
	body := `{"name":"orders","confirmation":"orders","config":{"connector.class":"demo","password":"secret-value"}}`
	call := func() *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/connectors", strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", "connect-create-1")
		addCSRF(t, mux, request)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		return response
	}
	first, second := call(), call()
	if first.Code != http.StatusOK || second.Code != http.StatusOK || connect.createCalls != 1 {
		t.Fatalf("first=%d second=%d calls=%d", first.Code, second.Code, connect.createCalls)
	}
	if len(audits.recorded) != 2 || audits.recorded[0].Operation != "kafka_connect.create.intent" || audits.recorded[1].Operation != "kafka_connect.create.result" {
		t.Fatalf("audits=%#v", audits.recorded)
	}
	for _, event := range audits.recorded {
		if strings.Contains(event.RequestJSON, "secret-value") {
			t.Fatal("connector secret escaped into audit")
		}
	}
}

func TestKafkaConnectConfigPreviewPreservesWriteOnlyValuesAndAppliesDiff(t *testing.T) {
	mux := http.NewServeMux()
	connect := &fakeKafkaConnect{
		currentConfig: map[string]string{"connector.class": "demo", "tasks.max": "1", "topic": "old", "database.password": "must-not-escape"},
		validation: kafkaconnect.Validation{Name: "demo", Errors: map[string][]string{}, Definitions: []kafkaconnect.ConfigDefinition{
			{Name: "database.password", Type: "PASSWORD", Required: true},
		}},
	}
	operations := &connectOperationStore{}
	audits := &fakeAuditStore{}
	New(Options{KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", Operations: operations, Audit: audits, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}}, CSRFSecret: []byte("connect-config-preview-test")}).Register(mux)
	requested := `{"connector.class":"demo","tasks.max":"2","topic":"new"}`
	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/connectors/orders/config/preview", strings.NewReader(`{"config":`+requested+`}`))
	previewRequest.Header.Set("Content-Type", "application/json")
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK || strings.Contains(previewResponse.Body.String(), "must-not-escape") {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview struct {
		PreviewToken string            `json:"preview_token"`
		CanApply     bool              `json:"can_apply"`
		Diff         connectConfigDiff `json:"diff"`
	}
	if json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.PreviewToken == "" || !preview.CanApply || len(preview.Diff.PreservedSecretKeys) != 1 || preview.Diff.PreservedSecretKeys[0] != "database.password" {
		t.Fatalf("preview=%+v body=%s", preview, previewResponse.Body.String())
	}
	applyBody := `{"preview_token":"` + preview.PreviewToken + `","confirmation":"orders","config":` + requested + `}`
	applyRequest := httptest.NewRequest(http.MethodPut, "/api/v1/kafka-connect/connectors/orders/config", strings.NewReader(applyBody))
	applyRequest.Header.Set("Content-Type", "application/json")
	applyRequest.Header.Set("Idempotency-Key", "connect-config-update-1")
	addCSRF(t, mux, applyRequest)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusOK || connect.updateCalls != 1 || connect.updatedConfig["database.password"] != "must-not-escape" || connect.updatedConfig["topic"] != "new" {
		t.Fatalf("apply status=%d calls=%d config=%+v body=%s", applyResponse.Code, connect.updateCalls, connect.updatedConfig, applyResponse.Body.String())
	}
	if len(audits.recorded) != 4 {
		t.Fatalf("audit events=%d", len(audits.recorded))
	}
	for _, event := range audits.recorded {
		if strings.Contains(event.RequestJSON, "must-not-escape") {
			t.Fatalf("connector secret escaped into audit: %s", event.RequestJSON)
		}
	}
}
