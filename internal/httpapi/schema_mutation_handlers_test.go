package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestSchemaPreviewAndRegisterRequireUnchangedPreview(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{}
	audit := &fakeAuditStore{}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081", Audit: audit, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)
	schema := `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}`

	preview := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions/preview", strings.NewReader(`{"schema_type":"AVRO","schema":`+jsonString(schema)+`}`))
	addCSRF(t, mux, preview)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, preview)
	var previewBody SchemaPreviewResponse
	if previewResponse.Code != http.StatusOK || json.Unmarshal(previewResponse.Body.Bytes(), &previewBody) != nil || !previewBody.Valid || previewBody.PreviewToken == "" {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}

	changed := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions", strings.NewReader(`{"schema_type":"AVRO","schema":"{}","preview_token":"`+previewBody.PreviewToken+`","confirmation":"REGISTER orders-value"}`))
	addCSRF(t, mux, changed)
	changedResponse := httptest.NewRecorder()
	mux.ServeHTTP(changedResponse, changed)
	if changedResponse.Code != http.StatusBadRequest || reader.lastSubject != "" {
		t.Fatalf("changed status=%d subject=%q body=%s", changedResponse.Code, reader.lastSubject, changedResponse.Body.String())
	}

	register := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions", strings.NewReader(`{"schema_type":"AVRO","schema":`+jsonString(schema)+`,"preview_token":"`+previewBody.PreviewToken+`","confirmation":"REGISTER orders-value"}`))
	addCSRF(t, mux, register)
	registerResponse := httptest.NewRecorder()
	mux.ServeHTTP(registerResponse, register)
	if registerResponse.Code != http.StatusOK || reader.lastSubject != "orders-value" {
		t.Fatalf("register status=%d subject=%q body=%s", registerResponse.Code, reader.lastSubject, registerResponse.Body.String())
	}
	for _, event := range audit.recorded {
		if strings.Contains(event.RequestJSON, "fields") || strings.Contains(event.RequestJSON, schema) {
			t.Fatalf("schema source leaked to audit: %#v", event)
		}
	}
}

func TestSchemaRegisterRejectsConcurrentSubjectVersion(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{subjects: []schemaregistry.Subject{{Name: "orders-value"}}, versions: []int{1}}
	New(Options{
		SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081", Audit: &fakeAuditStore{},
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	schema := `{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}`
	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions/preview", strings.NewReader(`{"schema_type":"AVRO","schema":`+jsonString(schema)+`}`))
	addCSRF(t, mux, previewRequest)
	previewResponse := httptest.NewRecorder()
	mux.ServeHTTP(previewResponse, previewRequest)
	var preview SchemaPreviewResponse
	if previewResponse.Code != http.StatusOK || json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.BaseVersion != 1 || preview.PreviewToken == "" {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	reader.versions = []int{1, 2}
	register := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions", strings.NewReader(`{"schema_type":"AVRO","schema":`+jsonString(schema)+`,"preview_token":"`+preview.PreviewToken+`","confirmation":"REGISTER orders-value"}`))
	addCSRF(t, mux, register)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, register)
	if response.Code != http.StatusConflict || reader.registerCalls != 0 {
		t.Fatalf("concurrent register status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestSchemaSubjectCompatibilityCanReturnToGlobalInheritance(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{globalCompat: schemaregistry.Compatibility{Level: "BACKWARD"}}
	audit := &fakeAuditStore{}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081", Audit: audit, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}}}).Register(mux)

	request := httptest.NewRequest(http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value/config", strings.NewReader(`{"confirmation":"INHERIT COMPATIBILITY orders-value"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("inherit compatibility status=%d body=%s", response.Code, response.Body.String())
	}
	if len(audit.recorded) != 2 || audit.recorded[0].Operation != "schema.compatibility_inherit.intent" || audit.recorded[1].Operation != "schema.compatibility_inherit.result" {
		t.Fatalf("unexpected compatibility audit: %#v", audit.recorded)
	}
}

func TestPermanentSchemaVersionDeletePerformsRequiredSoftDeleteFirst(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{versions: []int{1}}
	New(Options{
		SchemaRegistry:    reader,
		SchemaRegistryURL: "http://schema-registry:8081",
		Audit:             &fakeAuditStore{},
		Cluster:           kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value/versions/1", strings.NewReader(`{"permanent":true,"confirmation":"PERMANENT DELETE VERSION orders-value v1"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("permanent delete status=%d body=%s", response.Code, response.Body.String())
	}
	if len(reader.deleteVersions) != 2 || reader.deleteVersions[0].Permanent || !reader.deleteVersions[1].Permanent {
		t.Fatalf("delete sequence = %#v, want soft then permanent", reader.deleteVersions)
	}
}

func TestPermanentSchemaSubjectDeletePerformsRequiredSoftDeleteFirst(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{versions: []int{1, 2}}
	New(Options{
		SchemaRegistry:    reader,
		SchemaRegistryURL: "http://schema-registry:8081",
		Audit:             &fakeAuditStore{},
		Cluster:           kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"localhost:9092"}},
	}).Register(mux)
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value", strings.NewReader(`{"permanent":true,"confirmation":"PERMANENT DELETE SUBJECT orders-value"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("permanent subject delete status=%d body=%s", response.Code, response.Body.String())
	}
	if len(reader.deleteSubjects) != 2 || reader.deleteSubjects[0].Permanent || !reader.deleteSubjects[1].Permanent {
		t.Fatalf("delete sequence = %#v, want soft then permanent", reader.deleteSubjects)
	}
}

func jsonString(value string) string {
	payload, _ := json.Marshal(value)
	return string(payload)
}
