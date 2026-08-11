package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
)

func TestKSQLDBReadRoutesUseMetadataAndPullPermissions(t *testing.T) {
	tests := []struct {
		path       string
		capability access.Capability
		object     string
	}{
		{"/api/v1/ksqldb/info", access.CapabilityKSQLDBMetadataRead, ""},
		{"/api/v1/ksqldb/objects", access.CapabilityKSQLDBMetadataRead, ""},
		{"/api/v1/ksqldb/sources/ORDERS", access.CapabilityKSQLDBMetadataRead, "ORDERS"},
		{"/api/v1/ksqldb/queries/CSAS_1", access.CapabilityKSQLDBMetadataRead, "CSAS_1"},
		{"/api/v1/ksqldb/query?source=ORDERS", access.CapabilityKSQLDBPullQuery, "ORDERS"},
	}
	for _, test := range tests {
		request := httptest.NewRequest(http.MethodGet, test.path, nil)
		got, ok := routeAccessRequest(request, "cluster-a", false)
		if !ok || got.Capability != test.capability || got.Target.KSQLDBObject != test.object {
			t.Errorf("route %s access = %#v, %v", test.path, got, ok)
		}
	}
	for _, path := range []string{"/api/v1/ksqldb/pull-query", "/api/v1/ksqldb/push-query", "/api/v1/ksqldb/statements", "/api/v1/ksqldb/queries/CSAS_1/terminate"} {
		if _, ok := routeAccessRequest(httptest.NewRequest(http.MethodPost, path, nil), "cluster-a", false); ok {
			t.Errorf("body-derived route %s was authorized before handler classification", path)
		}
	}
}

func TestKSQLDBReadonlyClusterRejectsStatementExecution(t *testing.T) {
	reader := &fakeKSQLDBReader{}
	server := New(Options{KSQLDB: reader, KSQLDBURL: "http://ksqldb:8088"})
	request := jsonRequest("/api/v1/ksqldb/statements", map[string]any{"sql": "CREATE STREAM OUTPUT AS SELECT * FROM ORDERS;", "confirmation": "EXECUTE CREATE"})
	request = request.WithContext(activeClusterContext(request.Context(), activeClusterConfig{Kafka: kafka.ClusterConfig{ID: "readonly", Name: "Readonly", ReadOnly: true}, KSQLDBURL: "http://ksqldb:8088"}))
	response := httptest.NewRecorder()
	server.handleKSQLStatement(response, request)
	if response.Code != http.StatusForbidden || reader.lastSQL != "" {
		t.Fatalf("readonly execution status=%d sql=%q body=%s", response.Code, reader.lastSQL, response.Body.String())
	}
}

func TestKSQLDBStatementRequiresPreviewConfirmationAndAuditsWithoutSQL(t *testing.T) {
	reader := &fakeKSQLDBReader{}
	audit := &fakeAuditStore{}
	server := New(Options{KSQLDB: reader, KSQLDBURL: "http://ksqldb:8088", Audit: audit})

	preview := httptest.NewRecorder()
	server.handleKSQLStatementPreview(preview, jsonRequest("/api/v1/ksqldb/statements/preview", map[string]any{"sql": "DROP STREAM ORDERS;"}))
	if preview.Code != http.StatusOK || !strings.Contains(preview.Body.String(), `"required_confirmation":"DROP ORDERS"`) {
		t.Fatalf("preview response: %d %s", preview.Code, preview.Body.String())
	}

	rejected := httptest.NewRecorder()
	server.handleKSQLStatement(rejected, jsonRequest("/api/v1/ksqldb/statements", map[string]any{"sql": "DROP STREAM ORDERS;", "confirmation": "DROP"}))
	if rejected.Code != http.StatusBadRequest || reader.lastSQL != "" {
		t.Fatalf("invalid confirmation executed statement: %d %q", rejected.Code, reader.lastSQL)
	}

	applied := httptest.NewRecorder()
	server.handleKSQLStatement(applied, jsonRequest("/api/v1/ksqldb/statements", map[string]any{"sql": "DROP STREAM ORDERS;", "confirmation": "DROP ORDERS"}))
	if applied.Code != http.StatusOK || reader.lastSQL != "DROP STREAM ORDERS;" || len(audit.recorded) != 2 {
		t.Fatalf("execute response=%d sql=%q audit=%d body=%s", applied.Code, reader.lastSQL, len(audit.recorded), applied.Body.String())
	}
	for _, event := range audit.recorded {
		if strings.Contains(event.RequestJSON, "DROP STREAM") || event.Capability != string(access.CapabilityKSQLDBExecute) {
			t.Fatalf("unsafe or incorrect audit event: %#v", event)
		}
	}
}

func TestKSQLDBPullPushAndTerminateUseIndependentOperations(t *testing.T) {
	reader := &fakeKSQLDBReader{query: ksqldb.QueryResult{Columns: []string{"ID"}, Rows: [][]any{{"1"}}}}
	audit := &fakeAuditStore{}
	server := New(Options{KSQLDB: reader, KSQLDBURL: "http://ksqldb:8088", Audit: audit})

	pull := httptest.NewRecorder()
	server.handleKSQLPullSQL(pull, jsonRequest("/api/v1/ksqldb/pull-query", map[string]any{"sql": "SELECT * FROM ORDERS;", "row_limit": 10, "byte_limit": 4096}))
	if pull.Code != http.StatusOK || !strings.Contains(pull.Body.String(), `"rows":1`) {
		t.Fatalf("pull response: %d %s", pull.Code, pull.Body.String())
	}

	push := httptest.NewRecorder()
	server.handleKSQLPushQuery(push, jsonRequest("/api/v1/ksqldb/push-query", map[string]any{"sql": "SELECT * FROM ORDERS EMIT CHANGES;", "row_limit": 10, "byte_limit": 4096}))
	if push.Code != http.StatusOK || !strings.Contains(push.Body.String(), "event: data") || !strings.Contains(push.Body.String(), "event: complete") {
		t.Fatalf("push response: %d %s", push.Code, push.Body.String())
	}

	terminate := httptest.NewRecorder()
	server.handleKSQLQueryPath(terminate, jsonRequest("/api/v1/ksqldb/queries/CSAS_1/terminate", map[string]any{"confirmation": "TERMINATE CSAS_1"}))
	if terminate.Code != http.StatusOK || reader.terminated != "CSAS_1" || len(audit.recorded) != 2 {
		t.Fatalf("terminate response=%d query=%q audit=%d body=%s", terminate.Code, reader.terminated, len(audit.recorded), terminate.Body.String())
	}
}

func jsonRequest(path string, value any) *http.Request {
	payload, _ := json.Marshal(value)
	return httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload))
}
