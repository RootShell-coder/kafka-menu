package httpapi

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOpenAPIContractParsesAndIncludesPlatformEndpointLifecycle(t *testing.T) {
	payload, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(payload, &document); err != nil {
		t.Fatalf("parse OpenAPI YAML: %v", err)
	}
	source := string(payload)
	for _, required := range []string{
		"/api/v1/platform/endpoints/{endpointId}:",
		"operationId: createPlatformEndpoint",
		"operationId: updatePlatformEndpoint",
		"operationId: deletePlatformEndpoint",
		"PlatformCredentialMutation:",
		"/api/v1/kafka-connect/catalog/{owner}/{plugin}:",
		"operationId: listKafkaConnectManagedPlugins",
		"KafkaConnectCatalogDetailResponse:",
		"writeOnly: true",
	} {
		if !strings.Contains(source, required) {
			t.Fatalf("OpenAPI contract is missing %q", required)
		}
	}
}
