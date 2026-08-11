package httpapi

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type kafkaConnectTaskRow struct {
	ID     int    `json:"id"`
	State  string `json:"state"`
	Worker string `json:"worker"`
	LogURL string `json:"log_url,omitempty"`
	Failed bool   `json:"failed"`
}

type kafkaConnectConnectorRow struct {
	Name         string                `json:"name"`
	Type         string                `json:"type"`
	State        string                `json:"state"`
	Worker       string                `json:"worker"`
	EndpointID   string                `json:"endpoint_id,omitempty"`
	EndpointName string                `json:"endpoint_name,omitempty"`
	Tasks        []kafkaConnectTaskRow `json:"tasks"`
	Lifecycle    string                `json:"lifecycle"`
	FailedTasks  int                   `json:"failed_task_count"`
}

func connectRows(connectors []kafkaconnect.Connector, endpoint storage.PlatformEndpoint) []kafkaConnectConnectorRow {
	rows := make([]kafkaConnectConnectorRow, 0, len(connectors))
	for _, connector := range connectors {
		tasks := make([]kafkaConnectTaskRow, 0, len(connector.Tasks))
		failedTasks := 0
		for _, task := range connector.Tasks {
			failed := strings.EqualFold(task.State, "FAILED")
			if failed {
				failedTasks++
			}
			tasks = append(tasks, kafkaConnectTaskRow{
				ID: task.ID, State: task.State, Worker: task.Worker,
				LogURL: connectTaskLogURL(endpoint.TaskLogURLTemplate, connector.Name, task.ID),
				Failed: failed,
			})
		}
		rows = append(rows, kafkaConnectConnectorRow{
			Name: connector.Name, Type: connector.Type, State: connector.State, Worker: connector.Worker,
			EndpointID: endpoint.ID, EndpointName: endpoint.Name, Tasks: tasks,
			Lifecycle: connectorLifecycle(connector, failedTasks), FailedTasks: failedTasks,
		})
	}
	return rows
}

func connectorLifecycle(connector kafkaconnect.Connector, failedTasks int) string {
	switch strings.ToUpper(strings.TrimSpace(connector.State)) {
	case "FAILED":
		return "failed"
	case "PAUSED":
		return "paused"
	case "STOPPED":
		return "stopped"
	case "UNAVAILABLE":
		return "unavailable"
	case "RESTARTING", "UNASSIGNED":
		return "transitioning"
	case "RUNNING":
		if failedTasks > 0 {
			return "degraded"
		}
		for _, task := range connector.Tasks {
			if !strings.EqualFold(task.State, "RUNNING") {
				return "transitioning"
			}
		}
		return "healthy"
	default:
		if failedTasks > 0 {
			return "degraded"
		}
		return "unknown"
	}
}

func connectTaskLogURL(template, connector string, taskID int) string {
	if strings.TrimSpace(template) == "" {
		return ""
	}
	value := strings.NewReplacer(
		"{connector}", url.PathEscape(connector),
		"{task}", strconv.Itoa(taskID),
	).Replace(template)
	parsed, err := url.Parse(value)
	if err != nil || parsed.User != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return ""
	}
	return parsed.String()
}
