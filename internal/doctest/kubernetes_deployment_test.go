package doctest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const helmChartDir = "../../kubernetes/kafkamenu"

func TestHelmChartContainsProductionApplicationResources(t *testing.T) {
	required := []string{
		"Chart.yaml",
		"values.yaml",
		"values.schema.json",
		"templates/_helpers.tpl",
		"templates/configmap.yaml",
		"templates/deployment.yaml",
		"templates/ingress.yaml",
		"templates/networkpolicy.yaml",
		"templates/pvc.yaml",
		"templates/secret.yaml",
		"templates/service.yaml",
		"templates/serviceaccount.yaml",
		"templates/traefik-middleware.yaml",
	}
	for _, name := range required {
		if _, err := os.Stat(filepath.Join(helmChartDir, name)); err != nil {
			t.Errorf("required Helm chart file %q: %v", name, err)
		}
	}

	values := readYAMLMap(t, filepath.Join(helmChartDir, "values.yaml"))
	image := stringMap(t, values["image"], "image")
	if image["tag"] != "prod" {
		t.Errorf("Helm chart must deploy the prod image, got %v", image["tag"])
	}
	config := stringMap(t, values["config"], "config")
	if config["AUTH_MODE"] != "required" {
		t.Errorf("Helm chart must require authentication, got %v", config["AUTH_MODE"])
	}

	schema := readChartFile(t, "values.schema.json")
	var schemaDocument map[string]any
	if err := json.Unmarshal([]byte(schema), &schemaDocument); err != nil {
		t.Fatal(err)
	}
	requireChartText(t, schema, `"const": "prod"`, `"const": "required"`)
}

func TestHelmChartDeploysOnlyKafkaMenu(t *testing.T) {
	entries, err := os.ReadDir(filepath.Join(helmChartDir, "templates"))
	if err != nil {
		t.Fatal(err)
	}
	deploymentCount := 0
	for _, entry := range entries {
		if entry.IsDir() || (!strings.HasSuffix(entry.Name(), ".yaml") && !strings.HasSuffix(entry.Name(), ".tpl")) {
			continue
		}
		content := readChartFile(t, filepath.Join("templates", entry.Name()))
		deploymentCount += strings.Count(content, "kind: Deployment")
		for _, forbiddenKind := range []string{"kind: StatefulSet", "kind: DaemonSet"} {
			if strings.Contains(content, forbiddenKind) {
				t.Errorf("Helm chart must deploy only Kafka Menu, found %s in %s", forbiddenKind, entry.Name())
			}
		}
	}
	if deploymentCount != 1 {
		t.Errorf("Helm chart must contain exactly one application Deployment, got %d", deploymentCount)
	}
}

func TestHelmChartPreservesStorageAndSecurityContracts(t *testing.T) {
	values := readChartFile(t, "values.yaml")
	deployment := readChartFile(t, "templates/deployment.yaml")
	pvc := readChartFile(t, "templates/pvc.yaml")
	ingress := readChartFile(t, "templates/ingress.yaml")
	middleware := readChartFile(t, "templates/traefik-middleware.yaml")

	requireChartText(t, values,
		"runAsNonRoot: true",
		"readOnlyRootFilesystem: true",
		"allowPrivilegeEscalation: false",
		"contentTypeNosniff: true",
		"maxRequestBodyBytes: 1048576",
		"existingSecret: kafkamenu-secrets",
		"existingSecret: kafkamenu-root-bootstrap",
	)
	requireChartText(t, deployment,
		"image.tag=prod",
		"config.AUTH_MODE=required",
		"path: /healthz",
		"path: /readyz",
		"mountPath: /var/lib/kafkamenu",
		"chmod 0600 /managed/root/root.bcrypt",
	)
	if strings.Contains(deployment, "go test") {
		t.Error("production Helm deployment must not run tests")
	}
	requireChartText(t, pvc, "kind: PersistentVolumeClaim", "helm.sh/resource-policy: keep")
	requireChartText(t, ingress, "ingressClassName", "router.middlewares")
	requireChartText(t, middleware, ".Values.traefikMiddleware.headers", ".Values.traefikMiddleware.buffering")
}

func readYAMLMap(t *testing.T, path string) map[string]any {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(content, &document); err != nil {
		t.Fatal(err)
	}
	return document
}

func readChartFile(t *testing.T, name string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(helmChartDir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(content)
}

func requireChartText(t *testing.T, content string, values ...string) {
	t.Helper()
	for _, value := range values {
		if !strings.Contains(content, value) {
			t.Errorf("Helm chart contract is missing %q", value)
		}
	}
}
