package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestSchemaCapabilitiesExposeOnlyAdvertisedFeatures(t *testing.T) {
	mux := http.NewServeMux()
	reader := &fakeSchemaRegistryReader{capabilities: schemaregistry.Capabilities{
		SchemaTypes: []string{"AVRO", "JSON"}, MetadataAdvertised: true,
	}}
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/capabilities", nil))
	var body SchemaCapabilitiesResponse
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &body) != nil {
		t.Fatalf("capabilities status=%d body=%s", response.Code, response.Body.String())
	}
	if len(body.SchemaTypes) != 2 || !body.MetadataAdvertised || body.RuleSetAdvertised {
		t.Fatalf("unexpected capabilities: %#v", body)
	}
}

func TestSchemaPreviewRequiresAdvertisedAdvancedCapabilities(t *testing.T) {
	schema := `{"type":"record","name":"Order","fields":[]}`
	requestBody := `{"schema_type":"AVRO","schema":` + jsonString(schema) + `,"metadata":{"properties":{"owner":"payments"}}}`
	for _, test := range []struct {
		name       string
		capability bool
		wantStatus int
	}{
		{name: "not advertised", capability: false, wantStatus: http.StatusBadRequest},
		{name: "advertised", capability: true, wantStatus: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			mux := http.NewServeMux()
			reader := &fakeSchemaRegistryReader{capabilities: schemaregistry.Capabilities{SchemaTypes: []string{"AVRO"}, MetadataAdvertised: test.capability}}
			New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)
			request := httptest.NewRequest(http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions/preview", strings.NewReader(requestBody))
			addCSRF(t, mux, request)
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != test.wantStatus {
				t.Fatalf("preview status=%d body=%s", response.Code, response.Body.String())
			}
		})
	}
}
