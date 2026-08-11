package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestConnectRowsExpandSafeTaskLogLinks(t *testing.T) {
	t.Parallel()
	rows := connectRows([]kafkaconnect.Connector{{
		Name: "orders writer", Tasks: []kafkaconnect.TaskStatus{{ID: 7, State: "FAILED", Worker: "worker:8083"}},
	}}, storage.PlatformEndpoint{
		ID: "connect-a", Name: "Primary", TaskLogURLTemplate: "https://logs.example/connect/{connector}/task/{task}",
	})
	if len(rows) != 1 || len(rows[0].Tasks) != 1 {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	if got := rows[0].Tasks[0].LogURL; got != "https://logs.example/connect/orders%20writer/task/7" {
		t.Fatalf("unexpected task log URL %q", got)
	}
	if !rows[0].Tasks[0].Failed || rows[0].FailedTasks != 1 || rows[0].Lifecycle != "degraded" {
		t.Fatalf("expected safe degraded lifecycle, got %+v", rows[0])
	}
}

func TestConnectorLifecycleStates(t *testing.T) {
	t.Parallel()
	tests := []struct{ state, task, want string }{
		{"RUNNING", "RUNNING", "healthy"}, {"FAILED", "RUNNING", "failed"},
		{"PAUSED", "PAUSED", "paused"}, {"RUNNING", "UNASSIGNED", "transitioning"},
		{"UNAVAILABLE", "", "unavailable"},
	}
	for _, test := range tests {
		connector := kafkaconnect.Connector{State: test.state}
		if test.task != "" {
			connector.Tasks = []kafkaconnect.TaskStatus{{State: test.task}}
		}
		if got := connectorLifecycle(connector, 0); got != test.want {
			t.Errorf("connector %s task %s: got %s, want %s", test.state, test.task, got, test.want)
		}
	}
}

func TestPlatformEndpointResponseDoesNotExposeTaskLogTemplate(t *testing.T) {
	t.Parallel()
	row := platformEndpointResponse(storage.PlatformEndpoint{
		ID: "connect-a", Kind: storage.PlatformKafkaConnect, Name: "Primary",
		TaskLogURLTemplate: "https://logs.example/{connector}/{task}",
	}, true)
	payload, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	text := string(payload)
	if strings.Contains(text, "logs.example") || !strings.Contains(text, `"task_log_links_configured":true`) {
		t.Fatalf("unsafe or incomplete endpoint response: %s", text)
	}
}
