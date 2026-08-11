package httpapi

import (
	"os"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOpenAPIDocumentsSchemaRegistryMutations(t *testing.T) {
	payload, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatalf("read OpenAPI: %v", err)
	}
	var document struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(payload, &document); err != nil {
		t.Fatalf("parse OpenAPI YAML: %v", err)
	}
	want := map[string][]string{
		"/api/v1/schema-registry/subjects/{subject}/versions":                         {"get", "post"},
		"/api/v1/schema-registry/subjects/{subject}/versions/preview":                 {"post"},
		"/api/v1/schema-registry/subjects/{subject}/versions/{version}":               {"get", "delete"},
		"/api/v1/schema-registry/subjects/{subject}":                                  {"delete"},
		"/api/v1/schema-registry/subjects/{subject}/config":                           {"get", "put", "delete"},
		"/api/v1/schema-registry/config":                                              {"get", "put"},
		"/api/v1/schema-registry/capabilities":                                        {"get"},
		"/api/v1/schema-registry/subjects/{subject}/versions/{version}/referenced-by": {"get"},
	}
	for path, methods := range want {
		operations, ok := document.Paths[path]
		if !ok {
			t.Errorf("OpenAPI path %s is missing", path)
			continue
		}
		for _, method := range methods {
			if _, ok := operations[method]; !ok {
				t.Errorf("OpenAPI operation %s %s is missing", method, path)
			}
		}
	}
}
