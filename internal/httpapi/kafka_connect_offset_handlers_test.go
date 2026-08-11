package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
)

type fakeOffsetConnect struct {
	fakeKafkaConnect
	status        kafkaconnect.Connector
	snapshots     []kafkaconnect.ConnectorOffsets
	offsetReads   int
	altered       []kafkaconnect.ConnectorOffset
	resetCalls    int
	forceReadLast bool
}

func (f *fakeOffsetConnect) ConnectorStatus(context.Context, kafkaconnect.Config, string) (kafkaconnect.Connector, error) {
	return f.status, nil
}

func (f *fakeOffsetConnect) GetConnectorOffsets(context.Context, kafkaconnect.Config, string) (kafkaconnect.ConnectorOffsets, error) {
	if len(f.snapshots) == 0 {
		return kafkaconnect.ConnectorOffsets{}, nil
	}
	index := f.offsetReads
	if index >= len(f.snapshots) || f.forceReadLast {
		index = len(f.snapshots) - 1
	}
	f.offsetReads++
	return f.snapshots[index], nil
}

func (f *fakeOffsetConnect) AlterConnectorOffsets(_ context.Context, _ kafkaconnect.Config, _ string, offsets []kafkaconnect.ConnectorOffset) error {
	f.altered = offsets
	return nil
}

func (f *fakeOffsetConnect) ResetConnectorOffsets(context.Context, kafkaconnect.Config, string) error {
	f.resetCalls++
	return nil
}

func TestKafkaConnectOffsetsPreviewApplyAndVerify(t *testing.T) {
	current := kafkaconnect.ConnectorOffset{Partition: map[string]any{"file": "input.log"}, Offset: map[string]any{"position": json.Number("10")}}
	requested := kafkaconnect.ConnectorOffset{Partition: map[string]any{"file": "input.log"}, Offset: map[string]any{"position": json.Number("20")}}
	connect := &fakeOffsetConnect{
		fakeKafkaConnect: fakeKafkaConnect{workerInfo: kafkaconnect.WorkerInfo{Version: "4.0.0"}},
		status:           kafkaconnect.Connector{Name: "source", State: "STOPPED"},
		snapshots: []kafkaconnect.ConnectorOffsets{
			{Offsets: []kafkaconnect.ConnectorOffset{current}, Total: 1},
			{Offsets: []kafkaconnect.ConnectorOffset{current}, Total: 1},
			{Offsets: []kafkaconnect.ConnectorOffset{requested}, Total: 1},
		},
	}
	operations := &connectOperationStore{}
	audit := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{
		KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", Operations: operations, Audit: audit,
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}}, CSRFSecret: []byte("offset-preview-secret"),
	}).Register(mux)

	offsetRows := `[{"partition":[{"name":"file","type":"string","value":"input.log"}],"offset":[{"name":"position","type":"number","value":"20"}]}]`
	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/connectors/source/offsets/preview", strings.NewReader(`{"action":"alter","offsets":`+offsetRows+`}`))
	previewRequest.Header.Set("Content-Type", "application/json")
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview struct {
		PreviewToken string `json:"preview_token"`
		Confirmation string `json:"confirmation"`
	}
	if json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.PreviewToken == "" || preview.Confirmation != "ALTER OFFSETS source" {
		t.Fatalf("preview=%+v body=%s", preview, previewResponse.Body.String())
	}

	applyBody := `{"preview_token":"` + preview.PreviewToken + `","confirmation":"ALTER OFFSETS source","offsets":` + offsetRows + `}`
	applyRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/connectors/source/offsets/apply", strings.NewReader(applyBody))
	applyRequest.Header.Set("Content-Type", "application/json")
	applyRequest.Header.Set("Idempotency-Key", "connect-offset-alter-1")
	addCSRF(t, mux, applyRequest)
	applyResponse := httptest.NewRecorder()
	mux.ServeHTTP(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusOK || len(connect.altered) != 1 || connect.offsetReads != 3 {
		t.Fatalf("apply status=%d reads=%d altered=%+v body=%s", applyResponse.Code, connect.offsetReads, connect.altered, applyResponse.Body.String())
	}
	if len(audit.recorded) != 4 {
		t.Fatalf("audit events=%d", len(audit.recorded))
	}
	for _, event := range audit.recorded {
		if strings.Contains(event.RequestJSON, "input.log") || strings.Contains(event.RequestJSON, "position") {
			t.Fatalf("offset payload escaped into audit: %s", event.RequestJSON)
		}
	}
}

func TestConnectOffsetMappingPreservesLargeNumbersAndNestedValues(t *testing.T) {
	rows := []connectOffsetRow{{
		Partition: []connectOffsetField{{Name: "partition", Type: "number", Value: "9007199254740993"}},
		Offset: []connectOffsetField{
			{Name: "position", Type: "number", Value: "9223372036854775807"},
			{Name: "metadata", Type: "json", Value: `{"source":[1,true,null]}`},
		},
	}}
	offsets, err := decodeConnectOffsetRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	if got := offsets[0].Partition["partition"].(json.Number).String(); got != "9007199254740993" {
		t.Fatalf("partition number=%s", got)
	}
	if got := offsets[0].Offset["position"].(json.Number).String(); got != "9223372036854775807" {
		t.Fatalf("offset number=%s", got)
	}
	encoded := encodeConnectOffsetRows(offsets)
	if got := encoded[0].Offset[0]; got.Name != "metadata" || got.Type != "json" || got.Value != `{"source":[1,true,null]}` {
		t.Fatalf("nested value=%+v", got)
	}
	if got := encoded[0].Offset[1]; got.Name != "position" || got.Type != "number" || got.Value != "9223372036854775807" {
		t.Fatalf("large offset=%+v", got)
	}
}

func TestConnectOffsetMappingRejectsDuplicateAndTrailingJSON(t *testing.T) {
	for _, fields := range [][]connectOffsetField{
		{{Name: "file", Type: "string", Value: "a"}, {Name: "file", Type: "string", Value: "b"}},
		{{Name: "nested", Type: "json", Value: `{} false`}},
	} {
		if _, err := decodeConnectOffsetFields(fields); err == nil {
			t.Fatalf("fields should be rejected: %+v", fields)
		}
	}
}

func TestKafkaConnectOffsetMutationRequiresStoppedConnector(t *testing.T) {
	connect := &fakeOffsetConnect{
		fakeKafkaConnect: fakeKafkaConnect{workerInfo: kafkaconnect.WorkerInfo{Version: "4.0.0"}},
		status:           kafkaconnect.Connector{Name: "source", State: "RUNNING"},
	}
	server := New(Options{KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", Audit: &fakeAuditStore{}})
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/connectors/source/offsets/preview", strings.NewReader(`{"action":"reset"}`))
	server.handleKafkaConnector(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "connector_must_be_stopped") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestKafkaConnectOffsetsRejectKnownUnsupportedWorker(t *testing.T) {
	connect := &fakeOffsetConnect{
		fakeKafkaConnect: fakeKafkaConnect{workerInfo: kafkaconnect.WorkerInfo{Version: "3.4.1"}},
		status:           kafkaconnect.Connector{Name: "source", State: "STOPPED"},
	}
	server := New(Options{KafkaConnect: connect, KafkaConnectURL: "http://connect:8083"})
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kafka-connect/connectors/source/offsets", nil)
	server.handleKafkaConnector(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "connect_offsets_unsupported") || connect.offsetReads != 0 {
		t.Fatalf("status=%d reads=%d body=%s", response.Code, connect.offsetReads, response.Body.String())
	}
}

func TestKafkaConnectOffsetRoutesUseSeparateCapability(t *testing.T) {
	for _, path := range []string{
		"/api/v1/kafka-connect/connectors/source/offsets/preview",
		"/api/v1/kafka-connect/connectors/source/offsets/apply",
	} {
		request := httptest.NewRequest(http.MethodPost, path, nil)
		got, ok := routeAccessRequest(request, "local", false)
		if !ok || got.Capability != "kafka_connect.manage_offsets" {
			t.Fatalf("path=%s capability=%s ok=%v", path, got.Capability, ok)
		}
	}
}
