package storage

import (
	"strings"
	"testing"
)

func TestValidateTaskLogURLTemplate(t *testing.T) {
	t.Parallel()
	valid := "https://logs.example/search?connector={connector}&task={task}"
	if err := ValidateTaskLogURLTemplate(PlatformKafkaConnect, valid); err != nil {
		t.Fatalf("valid task log template rejected: %v", err)
	}
	for name, test := range map[string]struct {
		kind     PlatformEndpointKind
		template string
	}{
		"wrong kind":        {PlatformKSQLDB, valid},
		"missing connector": {PlatformKafkaConnect, "https://logs.example/task/{task}"},
		"missing task":      {PlatformKafkaConnect, "https://logs.example/{connector}"},
		"credentials":       {PlatformKafkaConnect, "https://user:secret@logs.example/{connector}/{task}"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateTaskLogURLTemplate(test.kind, test.template); err == nil {
				t.Fatalf("invalid task log template accepted: %q", test.template)
			}
		})
	}
}

func TestTaskLogURLTemplateMigrationIsEmbedded(t *testing.T) {
	t.Parallel()
	body, err := migrationFiles.ReadFile("migrations/postgres/050_platform_endpoint_task_logs.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"task_log_url_template", "length(task_log_url_template) <= 2048"} {
		if !strings.Contains(string(body), required) {
			t.Fatalf("migration missing %q", required)
		}
	}
}
