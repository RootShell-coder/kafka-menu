package doctest

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestGitLabCIDemonstratesDevelopmentAndProductionBuilds(t *testing.T) {
	payload, err := os.ReadFile("../../.gitlab-ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var pipeline map[string]any
	if err := yaml.Unmarshal(payload, &pipeline); err != nil {
		t.Fatal(err)
	}
	defaults, ok := pipeline["default"].(map[string]any)
	if !ok {
		t.Fatal("GitLab CI default section is missing")
	}
	if _, exists := defaults["variables"]; exists {
		t.Error("GitLab CI variables must not be nested under default")
	}
	if _, exists := pipeline["variables"]; !exists {
		t.Error("GitLab CI root variables section is missing")
	}

	development := gitLabJobScript(t, pipeline, "development")
	helmLint := gitLabJobScript(t, pipeline, "helm-lint")
	production := gitLabJobScript(t, pipeline, "production-build")
	publish := gitLabJobScript(t, pipeline, "production-publish")
	assertContains(t, development, "--target development")
	assertContains(t, development, "docker run --rm --entrypoint go")
	assertContains(t, development, "test ./...")
	assertContains(t, helmLint, "helm lint kubernetes/kafkamenu")
	assertContains(t, production, "--target production")
	assertContains(t, production, "docker/Dockerfile.connect")
	assertContains(t, publish, "docker push")
	assertContains(t, publish, "$CI_COMMIT_SHA")

	for name, script := range map[string]string{
		"development":        development,
		"production-build":   production,
		"production-publish": publish,
	} {
		for _, line := range strings.Split(script, "\n") {
			if strings.HasPrefix(line, "docker build ") && !strings.HasSuffix(line, " .") {
				t.Errorf("%s must build from the repository root: %s", name, line)
			}
		}
	}
}

func TestContainerPipelinesTestBuiltDevelopmentImage(t *testing.T) {
	payload, err := os.ReadFile("../../docker/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	dockerfile := string(payload)
	developmentStart := strings.Index(dockerfile, "FROM build-base AS development")
	productionStart := strings.Index(dockerfile, "FROM build-base AS production-build")
	if developmentStart < 0 || productionStart < developmentStart {
		t.Fatal("development and production build targets are required")
	}
	if strings.Contains(dockerfile[developmentStart:productionStart], "go test") {
		t.Error("development image must be built before tests run")
	}
	if strings.Contains(dockerfile[productionStart:], "go test") {
		t.Error("production target must not run tests")
	}

	workflowPayload, err := os.ReadFile("../../.github/workflows/development.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(workflowPayload)
	build := strings.Index(workflow, "uses: docker/build-push-action")
	testRun := strings.Index(workflow, "run: docker run --rm --entrypoint go")
	if build < 0 || testRun < build {
		t.Error("GitHub CI must build the development image before testing it")
	}
	assertContains(t, workflow, "load: true")
	assertContains(t, workflow, "test ./...")
}

func gitLabJobScript(t *testing.T, pipeline map[string]any, name string) string {
	t.Helper()
	job, ok := pipeline[name].(map[string]any)
	if !ok {
		t.Fatalf("GitLab CI job %q is missing", name)
	}
	lines, ok := job["script"].([]any)
	if !ok {
		t.Fatalf("GitLab CI job %q has no script", name)
	}
	result := make([]string, 0, len(lines))
	for _, line := range lines {
		result = append(result, fmt.Sprint(line))
	}
	return strings.Join(result, "\n")
}

func assertContains(t *testing.T, value, expected string) {
	t.Helper()
	if !strings.Contains(value, expected) {
		t.Errorf("expected %q in %q", expected, value)
	}
}
