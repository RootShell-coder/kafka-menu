package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

type connectConfigRequest struct {
	Name         string            `json:"name"`
	PluginClass  string            `json:"plugin_class"`
	Config       map[string]string `json:"config"`
	PreviewToken string            `json:"preview_token"`
	Confirmation string            `json:"confirmation"`
}
type connectActionRequest struct {
	Action       string `json:"action"`
	IncludeTasks bool   `json:"include_tasks"`
	OnlyFailed   bool   `json:"only_failed"`
	Confirmation string `json:"confirmation"`
}

func (s Server) handleCreateKafkaConnector(w http.ResponseWriter, r *http.Request) {
	var input connectConfigRequest
	if !readJSON(w, r, &input) {
		return
	}
	input.Name = strings.TrimSpace(input.Name)
	if input.Name == "" || len(input.Config) == 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_connector", "connector name and configuration are required")
		return
	}
	record, proceed := s.beginConnectMutation(w, r, "kafka_connect.create", input.Name, input.Confirmation, configKeyDetails(input.Config))
	if !proceed {
		return
	}
	err := s.connect.CreateConnector(r.Context(), s.connectConfig(r.Context()), input.Name, input.Config)
	s.finishConnectMutation(w, r, record, "kafka_connect.create", input.Name, configKeyDetails(input.Config), err)
}

func (s Server) handleKafkaConnector(w http.ResponseWriter, r *http.Request) {
	parts, ok := splitEscapedPath(w, strings.TrimPrefix(r.URL.EscapedPath(), "/api/v1/kafka-connect/connectors/"))
	if !ok || len(parts) == 0 {
		return
	}
	name := strings.TrimSpace(parts[0])
	if name == "" {
		writeAPIError(w, http.StatusNotFound, "not_found", "connector is required")
		return
	}
	if s.handleKafkaConnectorOffsets(w, r, name, parts) {
		return
	}
	if len(parts) == 2 && parts[1] == "topics" {
		s.handleKafkaConnectorTopics(w, r, name)
		return
	}
	if len(parts) == 2 && parts[1] == "validate" && r.Method == http.MethodPut {
		s.handleValidateKafkaConnector(w, r)
		return
	}
	if len(parts) == 2 && parts[1] == "config" && r.Method == http.MethodPut {
		s.handleUpdateKafkaConnector(w, r, name)
		return
	}
	if len(parts) == 3 && parts[1] == "config" && parts[2] == "preview" && r.Method == http.MethodPost {
		s.handlePreviewKafkaConnectorConfig(w, r, name)
		return
	}
	if len(parts) == 2 && parts[1] == "actions" && r.Method == http.MethodPost {
		s.handleKafkaConnectorAction(w, r, name)
		return
	}
	if len(parts) == 4 && parts[1] == "tasks" && parts[3] == "restart" && r.Method == http.MethodPost {
		task, err := strconv.Atoi(parts[2])
		if err != nil || task < 0 {
			writeAPIError(w, http.StatusBadRequest, "invalid_task", "task id must be non-negative")
			return
		}
		s.handleRestartKafkaConnectorTask(w, r, name, task)
		return
	}
	if len(parts) == 1 && r.Method == http.MethodDelete {
		var input connectActionRequest
		if !readJSON(w, r, &input) {
			return
		}
		record, proceed := s.beginConnectMutation(w, r, "kafka_connect.delete", name, input.Confirmation, nil)
		if !proceed {
			return
		}
		err := s.connect.DeleteConnector(r.Context(), s.connectConfig(r.Context()), name)
		s.finishConnectMutation(w, r, record, "kafka_connect.delete", name, nil, err)
		return
	}
	writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Kafka Connect operation is not supported")
}

func (s Server) handleValidateKafkaConnector(w http.ResponseWriter, r *http.Request) {
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectUpdate, access.Target{}) {
		return
	}
	var input connectConfigRequest
	if !readJSON(w, r, &input) {
		return
	}
	if strings.TrimSpace(input.PluginClass) == "" || len(input.Config) == 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_connector_config", "plugin_class and configuration are required")
		return
	}
	var configurationError string
	if !s.requireKafkaConnect(r.Context(), &configurationError) {
		writeAPIError(w, http.StatusServiceUnavailable, "kafka_connect_unavailable", configurationError)
		return
	}
	result, err := s.connect.ValidateConfig(r.Context(), s.connectConfig(r.Context()), strings.TrimSpace(input.PluginClass), input.Config)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_validation_failed", sanitizedOperationError(err))
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s Server) handleUpdateKafkaConnector(w http.ResponseWriter, r *http.Request, name string) {
	var input connectConfigRequest
	if !readJSON(w, r, &input) {
		return
	}
	if len(input.Config) == 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_connector", "complete connector configuration is required")
		return
	}
	s.applyKafkaConnectorConfigPreview(w, r, name, input)
}

func (s Server) handleKafkaConnectorAction(w http.ResponseWriter, r *http.Request, name string) {
	var input connectActionRequest
	if !readJSON(w, r, &input) {
		return
	}
	if input.Action != "pause" && input.Action != "resume" && input.Action != "stop" && input.Action != "restart" {
		writeAPIError(w, http.StatusBadRequest, "invalid_action", "action must be pause, resume, stop or restart")
		return
	}
	operation := "kafka_connect." + input.Action
	details := map[string]any{"include_tasks": input.IncludeTasks, "only_failed": input.OnlyFailed}
	record, proceed := s.beginConnectMutation(w, r, operation, name, input.Confirmation, details)
	if !proceed {
		return
	}
	var err error
	switch input.Action {
	case "pause":
		err = s.connect.PauseConnector(r.Context(), s.connectConfig(r.Context()), name)
	case "resume":
		err = s.connect.ResumeConnector(r.Context(), s.connectConfig(r.Context()), name)
	case "stop":
		err = s.connect.StopConnector(r.Context(), s.connectConfig(r.Context()), name)
	case "restart":
		err = s.connect.RestartConnector(r.Context(), s.connectConfig(r.Context()), name, input.IncludeTasks, input.OnlyFailed)
	}
	s.finishConnectMutation(w, r, record, operation, name, details, err)
}

func (s Server) handleRestartKafkaConnectorTask(w http.ResponseWriter, r *http.Request, name string, task int) {
	var input connectActionRequest
	if !readJSON(w, r, &input) {
		return
	}
	details := map[string]any{"task_id": task}
	record, proceed := s.beginConnectMutation(w, r, "kafka_connect.task.restart", name, input.Confirmation, details)
	if !proceed {
		return
	}
	err := s.connect.RestartTask(r.Context(), s.connectConfig(r.Context()), name, task)
	s.finishConnectMutation(w, r, record, "kafka_connect.task.restart", name, details, err)
}
