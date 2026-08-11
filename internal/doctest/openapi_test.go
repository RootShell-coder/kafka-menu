package doctest

import (
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOpenAPIContract(t *testing.T) {
	payload, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(payload, &document); err != nil {
		t.Fatalf("parse openapi.yaml: %v", err)
	}
	if document["openapi"] != "3.0.3" {
		t.Fatalf("openapi version = %#v", document["openapi"])
	}
	paths := stringMap(t, document["paths"], "paths")
	if len(paths) < 50 {
		t.Fatalf("documented paths = %d, want at least 50", len(paths))
	}

	operationIDs := map[string]string{}
	for path, rawPath := range paths {
		pathItem := stringMap(t, rawPath, path)
		for method, rawOperation := range pathItem {
			if !isHTTPMethod(method) {
				continue
			}
			operation := stringMap(t, rawOperation, method+" "+path)
			id, _ := operation["operationId"].(string)
			if id == "" {
				t.Fatalf("%s %s has no operationId", method, path)
			}
			if previous := operationIDs[id]; previous != "" {
				t.Fatalf("operationId %q is duplicated by %s and %s %s", id, previous, method, path)
			}
			operationIDs[id] = method + " " + path
		}
	}

	validateLocalRefs(t, document, document)
	validateRegisteredRoutes(t, paths)
}

func validateRegisteredRoutes(t *testing.T, paths map[string]any) {
	t.Helper()
	payload, err := os.ReadFile("../httpapi/server.go")
	if err != nil {
		t.Fatal(err)
	}
	matches := regexp.MustCompile(`mux\.HandleFunc\("([^"]+)"`).FindAllStringSubmatch(string(payload), -1)
	missing := make([]string, 0)
	for _, match := range matches {
		route := match[1]
		if route == "/auth/oidc/callback" || route == "/auth/oidc/login" {
			if _, ok := paths[route]; !ok {
				missing = append(missing, route)
			}
			continue
		}
		prefix := strings.TrimSuffix(route, "/")
		found := false
		for documented := range paths {
			if documented == prefix || strings.HasPrefix(documented, prefix+"/") {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, route)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		t.Fatalf("registered routes absent from OpenAPI: %v", missing)
	}
}

func validateLocalRefs(t *testing.T, root map[string]any, value any) {
	t.Helper()
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if key == "$ref" {
				ref, ok := child.(string)
				if !ok || !strings.HasPrefix(ref, "#/") || !localRefExists(root, ref) {
					t.Fatalf("invalid local ref %#v", child)
				}
			}
			validateLocalRefs(t, root, child)
		}
	case []any:
		for _, child := range typed {
			validateLocalRefs(t, root, child)
		}
	}
}

func localRefExists(root map[string]any, ref string) bool {
	var current any = root
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		values, ok := current.(map[string]any)
		if !ok {
			return false
		}
		current, ok = values[strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")]
		if !ok {
			return false
		}
	}
	return true
}

func stringMap(t *testing.T, value any, label string) map[string]any {
	t.Helper()
	result, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s is %T, want object", label, value)
	}
	return result
}

func isHTTPMethod(value string) bool {
	switch value {
	case "get", "post", "put", "patch", "delete", "head", "options", "trace":
		return true
	default:
		return false
	}
}
