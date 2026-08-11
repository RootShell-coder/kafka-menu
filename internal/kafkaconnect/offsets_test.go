package kafkaconnect

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConnectorOffsetsLifecycleUsesBoundedAPIs(t *testing.T) {
	requests := make([]string, 0, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/status"):
			_, _ = w.Write([]byte(`{"name":"source","type":"source","connector":{"state":"STOPPED","worker_id":"worker:8083"},"tasks":[]}`))
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`{"offsets":[{"partition":{"file":"input.log"},"offset":{"position":9007199254740993}}]}`))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	service := NewService()
	cfg := Config{URL: server.URL}

	status, err := service.ConnectorStatus(context.Background(), cfg, "source")
	if err != nil || status.State != "STOPPED" {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	offsets, err := service.GetConnectorOffsets(context.Background(), cfg, "source")
	if err != nil || offsets.Total != 1 || offsets.Offsets[0].Offset["position"].(json.Number).String() != "9007199254740993" {
		t.Fatalf("offsets=%+v err=%v", offsets, err)
	}
	if err := service.AlterConnectorOffsets(context.Background(), cfg, "source", offsets.Offsets); err != nil {
		t.Fatal(err)
	}
	if err := service.ResetConnectorOffsets(context.Background(), cfg, "source"); err != nil {
		t.Fatal(err)
	}
	want := []string{"GET /connectors/source/status", "GET /connectors/source/offsets", "PATCH /connectors/source/offsets", "DELETE /connectors/source/offsets"}
	if strings.Join(requests, "|") != strings.Join(want, "|") {
		t.Fatalf("requests=%v", requests)
	}
}

func TestAlterConnectorOffsetsRejectsUnboundedOrIncompleteInput(t *testing.T) {
	service := NewService()
	if service.AlterConnectorOffsets(context.Background(), Config{}, "source", nil) == nil {
		t.Fatal("empty offsets accepted")
	}
	offsets := make([]ConnectorOffset, maxConnectorOffsets+1)
	if service.AlterConnectorOffsets(context.Background(), Config{}, "source", offsets) == nil {
		t.Fatal("unbounded offsets accepted")
	}
	if service.AlterConnectorOffsets(context.Background(), Config{}, "source", []ConnectorOffset{{Partition: map[string]any{"file": "input.log"}}}) == nil {
		t.Fatal("incomplete offset accepted")
	}
}
