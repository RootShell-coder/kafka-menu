package kafkaconnect

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const maxResponseBytes int64 = 8 << 20
const maxConnectorSnapshot = 500
const connectorWorkers = 8

type Config struct {
	URL         string
	Timeout     time.Duration
	AuthType    string
	Username    string
	Password    string
	BearerToken string
}

type Connector struct {
	Name         string       `json:"name"`
	Type         string       `json:"type"`
	State        string       `json:"state"`
	Worker       string       `json:"worker"`
	EndpointID   string       `json:"endpoint_id,omitempty"`
	EndpointName string       `json:"endpoint_name,omitempty"`
	Tasks        []TaskStatus `json:"tasks"`
}

type TaskStatus struct {
	ID     int    `json:"id"`
	State  string `json:"state"`
	Worker string `json:"worker"`
}

type Plugin struct {
	Class   string `json:"class"`
	Type    string `json:"type"`
	Version string `json:"version"`
}

type ConnectorSnapshot struct {
	Connectors []Connector
	Total      int
	Truncated  bool
}

type Validation struct {
	Name        string              `json:"name"`
	ErrorCount  int                 `json:"error_count"`
	Errors      map[string][]string `json:"errors"`
	Definitions []ConfigDefinition  `json:"definitions"`
}

type ConfigDefinition struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	Required      bool   `json:"required"`
	Importance    string `json:"importance"`
	DisplayName   string `json:"display_name,omitempty"`
	Documentation string `json:"documentation,omitempty"`
	Group         string `json:"group,omitempty"`
	Order         int    `json:"order,omitempty"`
	Width         string `json:"width,omitempty"`
}

type Service struct{ client *http.Client }

func NewService() Service { return Service{client: &http.Client{}} }

func (s Service) ListConnectors(ctx context.Context, cfg Config) (ConnectorSnapshot, error) {
	var names []string
	if err := s.getJSON(ctx, cfg, "/connectors", &names); err != nil {
		return ConnectorSnapshot{}, err
	}
	sort.Strings(names)
	total := len(names)
	truncated := total > maxConnectorSnapshot
	if truncated {
		names = names[:maxConnectorSnapshot]
	}
	type result struct {
		index     int
		connector Connector
	}
	jobs := make(chan int)
	results := make(chan result, len(names))
	workers := connectorWorkers
	if len(names) < workers {
		workers = len(names)
	}
	for worker := 0; worker < workers; worker++ {
		go func() {
			for index := range jobs {
				connector, err := s.connector(ctx, cfg, names[index])
				if err != nil {
					connector = Connector{Name: names[index], State: "UNAVAILABLE", Tasks: []TaskStatus{}}
				}
				results <- result{index, connector}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for index := range names {
			select {
			case jobs <- index:
			case <-ctx.Done():
				return
			}
		}
	}()
	connectors := make([]Connector, len(names))
	received := 0
	for received < len(names) {
		select {
		case item := <-results:
			connectors[item.index] = item.connector
			received++
		case <-ctx.Done():
			return ConnectorSnapshot{}, fmt.Errorf("list Kafka Connect connector status: %w", ctx.Err())
		}
	}
	sort.Slice(connectors, func(i, j int) bool { return connectors[i].Name < connectors[j].Name })
	return ConnectorSnapshot{Connectors: connectors, Total: total, Truncated: truncated}, nil
}

func (s Service) ListPlugins(ctx context.Context, cfg Config) ([]Plugin, error) {
	plugins := []Plugin{}
	if err := s.getJSON(ctx, cfg, "/connector-plugins", &plugins); err != nil {
		return nil, err
	}
	sort.Slice(plugins, func(i, j int) bool { return plugins[i].Class < plugins[j].Class })
	return plugins, nil
}

func (s Service) ValidateConfig(ctx context.Context, cfg Config, class string, config map[string]string) (Validation, error) {
	var raw struct {
		Name       string `json:"name"`
		ErrorCount int    `json:"error_count"`
		Configs    []struct {
			Definition struct {
				Name          string `json:"name"`
				Type          string `json:"type"`
				Required      bool   `json:"required"`
				Importance    string `json:"importance"`
				DisplayName   string `json:"display_name"`
				Documentation string `json:"documentation"`
				Group         string `json:"group"`
				Order         int    `json:"order"`
				Width         string `json:"width"`
			} `json:"definition"`
			Value struct {
				Errors []string `json:"errors"`
			} `json:"value"`
		} `json:"configs"`
	}
	err := s.doJSON(ctx, cfg, http.MethodPut, "/connector-plugins/"+url.PathEscape(class)+"/config/validate", config, &raw)
	result := Validation{Name: raw.Name, ErrorCount: raw.ErrorCount, Errors: map[string][]string{}, Definitions: []ConfigDefinition{}}
	for _, item := range raw.Configs {
		definition := item.Definition
		if strings.TrimSpace(definition.Name) != "" {
			result.Definitions = append(result.Definitions, ConfigDefinition{Name: definition.Name, Type: definition.Type, Required: definition.Required, Importance: definition.Importance, DisplayName: definition.DisplayName, Documentation: definition.Documentation, Group: definition.Group, Order: definition.Order, Width: definition.Width})
		}
		if len(item.Value.Errors) > 0 {
			result.Errors[item.Definition.Name] = item.Value.Errors
		}
	}
	sort.SliceStable(result.Definitions, func(i, j int) bool {
		if result.Definitions[i].Group != result.Definitions[j].Group {
			return result.Definitions[i].Group < result.Definitions[j].Group
		}
		if result.Definitions[i].Order != result.Definitions[j].Order {
			return result.Definitions[i].Order < result.Definitions[j].Order
		}
		return result.Definitions[i].Name < result.Definitions[j].Name
	})
	return result, err
}

func (s Service) CreateConnector(ctx context.Context, cfg Config, name string, config map[string]string) error {
	return s.doJSON(ctx, cfg, http.MethodPost, "/connectors", struct {
		Name   string            `json:"name"`
		Config map[string]string `json:"config"`
	}{name, config}, nil)
}

func (s Service) UpdateConnector(ctx context.Context, cfg Config, name string, config map[string]string) error {
	return s.doJSON(ctx, cfg, http.MethodPut, "/connectors/"+url.PathEscape(name)+"/config", config, nil)
}

func (s Service) DeleteConnector(ctx context.Context, cfg Config, name string) error {
	return s.action(ctx, cfg, http.MethodDelete, name, "")
}
func (s Service) PauseConnector(ctx context.Context, cfg Config, name string) error {
	return s.action(ctx, cfg, http.MethodPut, name, "/pause")
}
func (s Service) ResumeConnector(ctx context.Context, cfg Config, name string) error {
	return s.action(ctx, cfg, http.MethodPut, name, "/resume")
}
func (s Service) StopConnector(ctx context.Context, cfg Config, name string) error {
	return s.action(ctx, cfg, http.MethodPut, name, "/stop")
}
func (s Service) RestartConnector(ctx context.Context, cfg Config, name string, includeTasks, onlyFailed bool) error {
	path := fmt.Sprintf("/restart?includeTasks=%t&onlyFailed=%t", includeTasks, onlyFailed)
	return s.action(ctx, cfg, http.MethodPost, name, path)
}
func (s Service) RestartTask(ctx context.Context, cfg Config, name string, taskID int) error {
	return s.action(ctx, cfg, http.MethodPost, name, fmt.Sprintf("/tasks/%d/restart", taskID))
}
func (s Service) action(ctx context.Context, cfg Config, method, name, suffix string) error {
	return s.doJSON(ctx, cfg, method, "/connectors/"+url.PathEscape(name)+suffix, nil, nil)
}

func (s Service) connector(ctx context.Context, cfg Config, name string) (Connector, error) {
	path := "/connectors/" + url.PathEscape(name)
	var status struct {
		Name      string `json:"name"`
		Type      string `json:"type"`
		Connector struct {
			State    string `json:"state"`
			WorkerID string `json:"worker_id"`
		} `json:"connector"`
		Tasks []struct {
			ID       int    `json:"id"`
			State    string `json:"state"`
			WorkerID string `json:"worker_id"`
		} `json:"tasks"`
	}
	if err := s.getJSON(ctx, cfg, path+"/status", &status); err != nil {
		return Connector{}, err
	}
	result := Connector{Name: status.Name, Type: status.Type, State: status.Connector.State, Worker: status.Connector.WorkerID, Tasks: make([]TaskStatus, 0, len(status.Tasks))}
	if result.Name == "" {
		result.Name = name
	}
	for _, task := range status.Tasks {
		result.Tasks = append(result.Tasks, TaskStatus{ID: task.ID, State: task.State, Worker: task.WorkerID})
	}
	return result, nil
}

func (s Service) getJSON(ctx context.Context, cfg Config, path string, target any) error {
	return s.doJSON(ctx, cfg, http.MethodGet, path, nil, target)
}

func (s Service) doJSON(ctx context.Context, cfg Config, method, path string, body, target any) error {
	base, err := validateURL(cfg.URL)
	if err != nil {
		return err
	}
	requestCtx := ctx
	if cfg.Timeout > 0 {
		var cancel context.CancelFunc
		requestCtx, cancel = context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()
	}
	var input io.Reader
	if body != nil {
		encoded, encodeErr := json.Marshal(body)
		if encodeErr != nil {
			return fmt.Errorf("encode Kafka Connect request: %w", encodeErr)
		}
		input = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(requestCtx, method, strings.TrimRight(base, "/")+path, input)
	if err != nil {
		return fmt.Errorf("create Kafka Connect request: %w", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if err := applyAuthentication(request, cfg); err != nil {
		return err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return fmt.Errorf("call Kafka Connect: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("Kafka Connect returned HTTP %d", response.StatusCode)
	}
	if target == nil || response.StatusCode == http.StatusNoContent {
		io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
		return nil
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, maxResponseBytes+1))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode Kafka Connect response: %w", err)
	}
	return nil
}

func validateURL(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("Kafka Connect URL is not configured")
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return "", fmt.Errorf("parse Kafka Connect URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("Kafka Connect URL must use http or https")
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("Kafka Connect URL host is required")
	}
	if parsed.User != nil {
		return "", fmt.Errorf("Kafka Connect URL must not contain credentials")
	}
	return parsed.String(), nil
}
