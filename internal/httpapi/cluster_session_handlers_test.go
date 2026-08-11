package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeSessionClusterStore struct {
	*fakeClusterStore
	sessionClusters map[string]string
}

func newFakeSessionClusterStore(clusters ...storage.Cluster) *fakeSessionClusterStore {
	return &fakeSessionClusterStore{fakeClusterStore: newFakeClusterStore(clusters...), sessionClusters: map[string]string{}}
}

func (f *fakeSessionClusterStore) GetSessionCluster(ctx context.Context, sessionID, defaultClusterID string) (storage.Cluster, error) {
	if id := f.sessionClusters[sessionID]; id != "" {
		if cluster, err := f.GetCluster(ctx, id); err == nil && cluster.Enabled {
			return cluster, nil
		}
	}
	if cluster, err := f.GetCluster(ctx, defaultClusterID); err == nil && cluster.Enabled {
		return cluster, nil
	}
	for _, cluster := range f.clusters {
		if cluster.Enabled {
			return cluster, nil
		}
	}
	return storage.Cluster{}, storage.ErrNotFound
}

func (f *fakeSessionClusterStore) SelectSessionClusterWithAudit(ctx context.Context, sessionID, clusterID string, event storage.AuditEvent) error {
	cluster, err := f.GetCluster(ctx, clusterID)
	if err != nil {
		return err
	}
	if !cluster.Enabled {
		return storage.ErrClusterDisabled
	}
	f.sessionClusters[sessionID] = clusterID
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeSessionClusterStore) ClearSessionCluster(_ context.Context, sessionID string) error {
	delete(f.sessionClusters, sessionID)
	return nil
}

func TestTestClusterEndpointUsesStoredClusterConfig(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore(storage.Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		ReadOnly:         true,
	})
	fakeKafka := &fakeKafkaMetadataReader{info: kafka.ClusterInfo{
		ClusterName:  "Local",
		ControllerID: 1,
		Brokers:      []kafka.Broker{{ID: 1}},
	}}
	New(Options{Clusters: store, Kafka: fakeKafka}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/local/test-connection", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body ClusterTestResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !body.Success || fakeKafka.testConnectionCalls != 1 {
		t.Fatalf("unexpected test response=%#v calls=%d", body, fakeKafka.testConnectionCalls)
	}
}

func TestExportImportClusterEndpointsOmitSecrets(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore(storage.Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092",
		SecretRef:        "postgres:kafka/local",
		ReadOnly:         true,
		Enabled:          true,
	})
	store.exportClusters = []storage.ClusterExport{{
		ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", ReadOnly: true, Enabled: true,
		PlatformEndpoints: []storage.PlatformEndpointExport{{
			ID: "local:ksqldb", Kind: storage.PlatformKSQLDB, Name: "Default", URL: "http://ksql:8088",
			Enabled: true, Default: true, RequestTimeoutMS: 10000, RowLimit: 500, ByteLimit: 32 << 20,
		}},
	}}
	New(Options{Clusters: store}).Register(mux)

	exportResponse := httptest.NewRecorder()
	mux.ServeHTTP(exportResponse, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/export", nil))
	if exportResponse.Code != http.StatusOK {
		t.Fatalf("export status = %d, want %d", exportResponse.Code, http.StatusOK)
	}
	if strings.Contains(exportResponse.Body.String(), "secret") {
		t.Fatalf("export response must not expose secrets: %s", exportResponse.Body.String())
	}
	if !strings.Contains(exportResponse.Body.String(), `"platform_endpoints"`) || !strings.Contains(exportResponse.Body.String(), `"http://ksql:8088"`) || strings.Contains(exportResponse.Body.String(), "credential_ref") {
		t.Fatalf("export response has invalid normalized endpoints: %s", exportResponse.Body.String())
	}

	importBody := []byte(fmt.Sprintf(`{"clusters":[%s]}`, `{
		"id":"imported",
		"name":"Imported",
		"bootstrap_servers":["kafka:9092"],
		"kafka_version":"4.0.0",
		"platform_endpoints":[{"id":"imported:ksqldb","kind":"ksqldb","name":"Default","url":"http://imported-ksql:8088","enabled":true,"default":true,"request_timeout_ms":10000,"row_limit":100,"byte_limit":1048576}],
		"readonly":true,
		"enabled":true
	}`))
	importResponse := httptest.NewRecorder()
	importRequest := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/import", bytes.NewReader(importBody))
	addCSRF(t, mux, importRequest)
	mux.ServeHTTP(importResponse, importRequest)
	if importResponse.Code != http.StatusOK {
		t.Fatalf("import status = %d, want %d: %s", importResponse.Code, http.StatusOK, importResponse.Body.String())
	}
	if len(store.imported) != 1 || store.imported[0].ID != "imported" || store.imported[0].BootstrapServers != "kafka:9092" || len(store.imported[0].PlatformEndpoints) != 1 {
		t.Fatalf("unexpected imported clusters: %#v", store.imported)
	}
}

func TestImportClustersRejectsUnsupportedSASLMechanism(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/import", bytes.NewReader([]byte(`{
		"clusters":[{
			"id":"invalid-import",
			"name":"Invalid import",
			"bootstrap_servers":["kafka:9092"],
			"kafka_version":"4.0.0",
			"sasl_mechanism":"PLAINTEXT",
			"readonly":true,
			"enabled":true
		}]
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusBadRequest, response.Body.String())
	}
	if len(store.imported) != 0 {
		t.Fatalf("invalid clusters should not be imported: %#v", store.imported)
	}
}
