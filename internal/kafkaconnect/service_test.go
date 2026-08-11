package kafkaconnect

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServiceListsConnectorsAndPlugins(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/connectors":
			_, _ = w.Write([]byte(`["sink-b","source-a"]`))
		case "/connectors/source-a/status":
			_, _ = w.Write([]byte(`{"name":"source-a","type":"source","connector":{"state":"RUNNING","worker_id":"worker:8083"},"tasks":[{"id":0,"state":"RUNNING","worker_id":"worker:8083","trace":"password=must-not-escape"}]}`))
		case "/connectors/sink-b/status":
			_, _ = w.Write([]byte(`{"name":"sink-b","type":"sink","connector":{"state":"FAILED","worker_id":"worker:8083"},"tasks":[]}`))
		case "/connector-plugins":
			_, _ = w.Write([]byte(`[{"class":"FileStreamSource","type":"source","version":"1"}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	service := NewService()
	cfg := Config{URL: server.URL, Timeout: time.Second}
	snapshot, err := service.ListConnectors(context.Background(), cfg)
	connectors := snapshot.Connectors
	if err != nil || len(connectors) != 2 || connectors[0].Name != "sink-b" || connectors[1].Tasks[0].State != "RUNNING" {
		t.Fatalf("connectors=%#v err=%v", connectors, err)
	}
	plugins, err := service.ListPlugins(context.Background(), cfg)
	if err != nil || len(plugins) != 1 || plugins[0].Class != "FileStreamSource" {
		t.Fatalf("plugins=%#v err=%v", plugins, err)
	}
}

func TestListConnectorsBoundsLargeSnapshot(t *testing.T) {
	names := make([]string, 501)
	for index := range names {
		names[index] = fmt.Sprintf("connector-%03d", index)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/connectors" {
			_ = json.NewEncoder(w).Encode(names)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/status") {
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/connectors/"), "/status")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "type": "source", "connector": map[string]string{"state": "RUNNING", "worker_id": "worker"}, "tasks": []any{}})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	snapshot, err := NewService().ListConnectors(context.Background(), Config{URL: server.URL, Timeout: 10 * time.Second})
	if err != nil || snapshot.Total != 501 || !snapshot.Truncated || len(snapshot.Connectors) != maxConnectorSnapshot {
		t.Fatalf("snapshot=%#v err=%v", snapshot, err)
	}
}

func TestServiceRejectsCredentialsInURL(t *testing.T) {
	_, err := NewService().ListPlugins(context.Background(), Config{URL: "http://user:secret@connect:8083"})
	if err == nil {
		t.Fatal("credential-bearing URL was accepted")
	}
}

func TestServiceReadsBoundedConnectorTopics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/connectors/orders sink/topics" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"orders sink":{"topics":["orders.retry","orders.created"]}}`))
	}))
	defer server.Close()
	topics, err := NewService().ConnectorTopics(context.Background(), Config{URL: server.URL, Timeout: time.Second}, "orders sink")
	if err != nil || strings.Join(topics, ",") != "orders.created,orders.retry" {
		t.Fatalf("topics=%v err=%v", topics, err)
	}
}

func TestServiceConnectorLifecycle(t *testing.T) {
	seen := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen[r.Method+" "+r.URL.RequestURI()]++
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/connector-plugins/demo/config/validate" {
			_, _ = w.Write([]byte(`{"name":"demo","error_count":1,"configs":[{"definition":{"name":"topic","type":"STRING","required":true,"importance":"HIGH","display_name":"Topic","documentation":"Source topic","group":"Common","order":2,"default_value":"must-not-escape"},"value":{"value":"secret-value","errors":["required"]}}]}`))
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/connectors" {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/connectors/orders/config" {
			_, _ = w.Write([]byte(`{"connector.class":"demo","database.password":"server-only"}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	service, cfg := NewService(), Config{URL: server.URL, Timeout: time.Second}
	validation, err := service.ValidateConfig(context.Background(), cfg, "demo", map[string]string{"connector.class": "demo"})
	if err != nil || validation.ErrorCount != 1 || len(validation.Errors["topic"]) != 1 || len(validation.Definitions) != 1 || validation.Definitions[0].Name != "topic" || validation.Definitions[0].Type != "STRING" || !validation.Definitions[0].Required {
		t.Fatalf("validation=%#v err=%v", validation, err)
	}
	encoded, _ := json.Marshal(validation)
	if bytes.Contains(encoded, []byte("must-not-escape")) || bytes.Contains(encoded, []byte("secret-value")) {
		t.Fatalf("validation exposed connector values: %s", encoded)
	}
	if err := service.CreateConnector(context.Background(), cfg, "orders", map[string]string{"connector.class": "demo"}); err != nil {
		t.Fatal(err)
	}
	config, err := service.GetConnectorConfig(context.Background(), cfg, "orders")
	if err != nil || config["database.password"] != "server-only" {
		t.Fatalf("config=%v err=%v", config, err)
	}
	if err := service.UpdateConnector(context.Background(), cfg, "orders", map[string]string{"connector.class": "demo"}); err != nil {
		t.Fatal(err)
	}
	_ = service.PauseConnector(context.Background(), cfg, "orders")
	_ = service.ResumeConnector(context.Background(), cfg, "orders")
	_ = service.StopConnector(context.Background(), cfg, "orders")
	_ = service.RestartConnector(context.Background(), cfg, "orders", true, true)
	_ = service.RestartTask(context.Background(), cfg, "orders", 2)
	_ = service.DeleteConnector(context.Background(), cfg, "orders")
	for _, request := range []string{"GET /connectors/orders/config", "PUT /connectors/orders/config", "PUT /connectors/orders/pause", "PUT /connectors/orders/resume", "PUT /connectors/orders/stop", "POST /connectors/orders/restart?includeTasks=true&onlyFailed=true", "POST /connectors/orders/tasks/2/restart", "DELETE /connectors/orders"} {
		if seen[request] != 1 {
			t.Errorf("missing request %s: %#v", request, seen)
		}
	}
}
