package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

func TestSchemaRegistryRoutesRequireGranularCapabilities(t *testing.T) {
	tests := []struct {
		method string
		path   string
		want   access.Capability
	}{
		{http.MethodGet, "/api/v1/schema-registry/subjects", access.CapabilitySchemaRegistryRead},
		{http.MethodGet, "/api/v1/schema-registry/capabilities", access.CapabilitySchemaRegistryRead},
		{http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions/preview", access.CapabilitySchemaRegistryCreate},
		{http.MethodPost, "/api/v1/schema-registry/subjects/orders-value/versions", access.CapabilitySchemaRegistryCreate},
		{http.MethodPut, "/api/v1/schema-registry/config", access.CapabilitySchemaRegistryUpdateCompatibility},
		{http.MethodPut, "/api/v1/schema-registry/subjects/orders-value/config", access.CapabilitySchemaRegistryUpdateCompatibility},
		{http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value/config", access.CapabilitySchemaRegistryUpdateCompatibility},
		{http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value/versions/3", access.CapabilitySchemaRegistryDeleteVersion},
		{http.MethodDelete, "/api/v1/schema-registry/subjects/orders-value", access.CapabilitySchemaRegistryDeleteSubject},
	}
	for _, test := range tests {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.path, nil)
			got, ok := routeAccessRequest(request, "cluster-a", false)
			if !ok || got.Capability != test.want || got.Target.ClusterID != "cluster-a" {
				t.Fatalf("route access = %#v, ok=%v; want capability %q", got, ok, test.want)
			}
		})
	}
}
