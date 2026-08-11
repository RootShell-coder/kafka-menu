package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestSchemaIDEndpointReturnsSchemaAndSubjectVersions(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{
		versions: []int{1, 3},
		schema: schemaregistry.Schema{
			Subject: "orders-value", SchemaType: "JSON", Schema: `{"type":"object"}`,
			References: []schemaregistry.SchemaReference{{Name: "common", Subject: "common-value", Version: 2}},
		},
	}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/schemas/ids/42", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	var body SchemaIDResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Schema.ID != 42 || body.Schema.SchemaType != "JSON" || len(body.Versions) != 2 || body.Versions[1].Version != 3 {
		t.Fatalf("unexpected response: %#v", body)
	}
}

func TestSchemaIDEndpointRejectsInvalidID(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{SchemaRegistry: &fakeSchemaRegistryReader{}, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/schemas/ids/not-a-number", nil))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
}
