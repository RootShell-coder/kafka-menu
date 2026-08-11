package kafkaconnect

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWorkerInfoAndCapabilities(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"version":"4.0.0","commit":"abc123","kafka_cluster_id":"cluster-a"}`))
	}))
	defer server.Close()

	info, err := NewService().WorkerInfo(context.Background(), Config{URL: server.URL, Timeout: time.Second})
	if err != nil || info.Version != "4.0.0" || info.KafkaClusterID != "cluster-a" {
		t.Fatalf("worker info = %#v, err=%v", info, err)
	}
	capabilities := CapabilitiesForVersion(info.Version)
	if capabilities.ConnectorOffsets != CapabilitySupported || capabilities.StopConnector != CapabilitySupported {
		t.Fatalf("capabilities = %#v", capabilities)
	}
}

func TestVendorWorkerVersionKeepsOptionalCapabilitiesUnknown(t *testing.T) {
	capabilities := CapabilitiesForVersion("7.6.1-ccs")
	if capabilities.ConnectorOffsets != CapabilityUnknown || capabilities.Source != "worker_version_unknown" {
		t.Fatalf("capabilities = %#v", capabilities)
	}
}
