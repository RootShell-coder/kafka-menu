package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestSchemaReferencedByEndpointResolvesNavigableVersions(t *testing.T) {
	reader := &fakeSchemaRegistryReader{
		referencedBy: []int{42, 7},
		versionsByID: map[int][]schemaregistry.SchemaVersion{
			42: {{Subject: "orders-value", Version: 3}},
			7:  {{Subject: "archive-value", Version: 1}, {Subject: "orders-value", Version: 3}},
		},
	}
	mux := http.NewServeMux()
	New(Options{SchemaRegistry: reader, SchemaRegistryURL: "http://schema-registry:8081"}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects/common-value/versions/2/referenced-by", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	var body SchemaReferencedByResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(body.Versions) != 2 || body.Versions[0].Subject != "archive-value" || body.Versions[1].Subject != "orders-value" {
		t.Fatalf("unexpected versions: %#v", body.Versions)
	}
}
