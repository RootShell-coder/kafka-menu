package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type fakeBrokerRefreshTrigger struct {
	clusterIDs []string
}

func (f *fakeBrokerRefreshTrigger) Trigger(clusterID string) {
	f.clusterIDs = append(f.clusterIDs, clusterID)
}

func TestBrokerRefreshEndpointQueuesActiveCluster(t *testing.T) {
	trigger := &fakeBrokerRefreshTrigger{}
	server := New(Options{
		Cluster:       kafka.ClusterConfig{ID: "local", Name: "Local"},
		BrokerRefresh: trigger,
	})
	response := httptest.NewRecorder()
	server.handleBrokerRefresh(response, httptest.NewRequest(http.MethodPost, "/api/v1/brokers/refresh", nil))

	if response.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusAccepted)
	}
	var body brokerRefreshResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !body.Accepted || len(trigger.clusterIDs) != 1 || trigger.clusterIDs[0] != "local" {
		t.Fatalf("unexpected refresh result: body=%#v clusters=%#v", body, trigger.clusterIDs)
	}
}

func TestBrokerRefreshEndpointRequiresPOST(t *testing.T) {
	server := New(Options{BrokerRefresh: &fakeBrokerRefreshTrigger{}})
	response := httptest.NewRecorder()
	server.handleBrokerRefresh(response, httptest.NewRequest(http.MethodGet, "/api/v1/brokers/refresh", nil))
	if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != "POST" {
		t.Fatalf("unexpected method response: status=%d allow=%q", response.Code, response.Header().Get("Allow"))
	}
}
