package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestKafkaConnectCatalogRoutesRequireClusterRead(t *testing.T) {
	for _, path := range []string{"/api/v1/kafka-connect/catalog", "/api/v1/kafka-connect/catalog/acme/jdbc"} {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		got, ok := routeAccessRequest(request, "local", false)
		if !ok || got.Capability != access.CapabilityKafkaConnectClusterRead {
			t.Fatalf("GET %s capability=%s ok=%v", path, got.Capability, ok)
		}
	}
}

func TestKafkaConnectPluginInstallRoutesUseSeparateCapability(t *testing.T) {
	for _, suffix := range []string{"preview", "apply"} {
		path := "/api/v1/kafka-connect/catalog/acme/jdbc/install/" + suffix
		request := httptest.NewRequest(http.MethodPost, path, nil)
		got, ok := routeAccessRequest(request, "local", false)
		if !ok || got.Capability != access.CapabilityKafkaConnectInstallPlugin {
			t.Fatalf("POST %s capability=%s ok=%v", path, got.Capability, ok)
		}
	}
}

func TestKafkaConnectPluginRemoveRoutesUseSeparateCapability(t *testing.T) {
	for _, suffix := range []string{"preview", "apply"} {
		path := "/api/v1/kafka-connect/catalog/acme/jdbc/remove/" + suffix
		request := httptest.NewRequest(http.MethodPost, path, nil)
		got, ok := routeAccessRequest(request, "local", false)
		if !ok || got.Capability != access.CapabilityKafkaConnectRemovePlugin {
			t.Fatalf("POST %s capability=%s ok=%v", path, got.Capability, ok)
		}
	}
}

func TestKafkaConnectCatalogFiltersAndPaginates(t *testing.T) {
	installer := &fakeConnectPluginInstaller{components: []connectinstaller.Component{{Owner: "acme", Name: "jdbc-source", Version: "1.0.0"}, {Owner: "acme", Name: "jdbc-sink", Version: "2.0.0"}, {Owner: "other", Name: "redis", Version: "3.0.0"}}}
	server := New(Options{KafkaConnectURL: "http://connect:8083", ConnectPluginInstaller: installer})
	path := "/api/v1/kafka-connect/catalog?filter=jdbc&page_size=1"
	response := httptest.NewRecorder()
	server.handleKafkaConnectCatalog(response, httptest.NewRequest(http.MethodGet, path, nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"name":"jdbc-sink"`) || !strings.Contains(response.Body.String(), `"total":2`) || !strings.Contains(response.Body.String(), `"next_page_token"`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestKafkaConnectCatalogListsOnlyManagedComponents(t *testing.T) {
	installer := &fakeConnectPluginInstaller{components: []connectinstaller.Component{{Owner: "acme", Name: "jdbc", Version: "2.0.0"}}}
	server := New(Options{KafkaConnectURL: "http://connect:8083", ConnectPluginInstaller: installer})
	response := httptest.NewRecorder()
	server.handleKafkaConnectCatalog(response, httptest.NewRequest(http.MethodGet, "/api/v1/kafka-connect/catalog", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"installed_version":"2.0.0"`) || !strings.Contains(response.Body.String(), `"total":1`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestKafkaConnectManagedPluginDetailIncludesWorkerVersion(t *testing.T) {
	connect := &fakeKafkaConnect{workerInfo: kafkaconnect.WorkerInfo{Version: "4.0.0"}}
	installer := &fakeConnectPluginInstaller{components: []connectinstaller.Component{{Owner: "acme", Name: "jdbc", Version: "2.0.0"}}}
	server := New(Options{KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", ConnectPluginInstaller: installer})
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/kafka-connect/catalog/acme/jdbc", nil)
	server.handleKafkaConnectCatalogPath(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"worker_version":"4.0.0"`) || !strings.Contains(response.Body.String(), `"compatibility":"installed"`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

type fakeConnectPluginInstaller struct {
	connect    *fakeKafkaConnect
	mu         sync.Mutex
	components []connectinstaller.Component
}

func (f *fakeConnectPluginInstaller) Available(context.Context, string) error { return nil }
func (f *fakeConnectPluginInstaller) List(context.Context, string) ([]connectinstaller.Component, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]connectinstaller.Component(nil), f.components...), nil
}
func (f *fakeConnectPluginInstaller) Stage(_ context.Context, _ string, component connectinstaller.Component, _ io.Reader) (connectinstaller.StagedArchive, error) {
	return connectinstaller.StagedArchive{StageID: "0123456789abcdef0123456789abcdef", SHA256: strings.Repeat("a", 64), Owner: component.Owner, Name: component.Name, Version: component.Version, SizeBytes: 1024}, nil
}
func (f *fakeConnectPluginInstaller) Install(_ context.Context, _ string, staged connectinstaller.StagedArchive) (connectinstaller.Result, error) {
	f.mu.Lock()
	f.components = append(f.components, connectinstaller.Component{Owner: staged.Owner, Name: staged.Name, Version: staged.Version})
	f.mu.Unlock()
	f.connect.plugins = append(f.connect.plugins, kafkaconnect.Plugin{Class: "io.acme.JdbcConnector", Type: "source", Version: "null"})
	return connectinstaller.Result{Status: "installed", RestartRequired: true}, nil
}
func (f *fakeConnectPluginInstaller) Remove(_ context.Context, _ string, coordinate string) (connectinstaller.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	kept := f.components[:0]
	for _, component := range f.components {
		if component.Owner+"/"+component.Name+":"+component.Version != coordinate {
			kept = append(kept, component)
		}
	}
	f.components = kept
	return connectinstaller.Result{Status: "removed", RestartRequired: true}, nil
}

func TestKafkaConnectPluginInstallPreviewApplyAndLoadedVerification(t *testing.T) {
	connect := &fakeKafkaConnect{plugins: []kafkaconnect.Plugin{{Class: "org.apache.Base", Type: "source", Version: "4.0.0"}}}
	operations := &connectOperationStore{}
	audits := &fakeAuditStore{}
	server := New(Options{
		KafkaConnect: connect, KafkaConnectURL: "http://connect:8083",
		ConnectPluginInstaller: &fakeConnectPluginInstaller{connect: connect}, Operations: operations, Audit: audits,
		Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}}, CSRFSecret: []byte("connect-plugin-install-preview-test"),
	})
	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/acme/jdbc/install/preview?version=2.0.0", strings.NewReader("zip bytes"))
	previewRequest.Header.Set("Content-Type", "application/zip")
	previewResponse := httptest.NewRecorder()
	server.handleKafkaConnectCatalogPath(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview struct {
		Token        string `json:"preview_token"`
		Confirmation string `json:"confirmation"`
	}
	if json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.Token == "" || preview.Confirmation != "INSTALL PLUGIN acme/jdbc:2.0.0" {
		t.Fatalf("preview=%+v body=%s", preview, previewResponse.Body.String())
	}
	applyBody := `{"version":"2.0.0","preview_token":"` + preview.Token + `","confirmation":"` + preview.Confirmation + `"}`
	applyRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/acme/jdbc/install/apply", strings.NewReader(applyBody))
	applyRequest.Header.Set("Content-Type", "application/json")
	applyRequest.Header.Set("Idempotency-Key", "connect-plugin-install-1")
	applyResponse := httptest.NewRecorder()
	server.handleKafkaConnectCatalogPath(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusAccepted {
		t.Fatalf("apply status=%d body=%s", applyResponse.Code, applyResponse.Body.String())
	}
	waitForConnectOperationStatus(t, operations, storage.OperationSucceeded)
	if len(audits.recorded) != 4 {
		t.Fatalf("audit events=%d", len(audits.recorded))
	}
}

func TestKafkaConnectPluginRemovePreviewApplyAndManifestVerification(t *testing.T) {
	connect := &fakeKafkaConnect{plugins: []kafkaconnect.Plugin{{Class: "io.acme.JdbcConnector", Type: "source", Version: "null"}}}
	installer := &fakeConnectPluginInstaller{connect: connect, components: []connectinstaller.Component{{Owner: "acme", Name: "jdbc", Version: "2.0.0"}}}
	operations := &connectOperationStore{}
	audits := &fakeAuditStore{}
	server := New(Options{
		KafkaConnect: connect, KafkaConnectURL: "http://connect:8083", ConnectPluginInstaller: installer,
		Operations: operations, Audit: audits, Cluster: kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}},
		CSRFSecret: []byte("connect-plugin-remove-preview-test"),
	})
	previewRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/acme/jdbc/remove/preview", strings.NewReader(`{"version":"2.0.0"}`))
	previewRequest.Header.Set("Content-Type", "application/json")
	previewResponse := httptest.NewRecorder()
	server.handleKafkaConnectCatalogPath(previewResponse, previewRequest)
	if previewResponse.Code != http.StatusOK {
		t.Fatalf("preview status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	var preview struct {
		Token        string `json:"preview_token"`
		Confirmation string `json:"confirmation"`
	}
	if json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.Token == "" || preview.Confirmation != "REMOVE PLUGIN acme/jdbc:2.0.0" {
		t.Fatalf("preview=%+v body=%s", preview, previewResponse.Body.String())
	}
	applyBody := `{"version":"2.0.0","preview_token":"` + preview.Token + `","confirmation":"` + preview.Confirmation + `"}`
	applyRequest := httptest.NewRequest(http.MethodPost, "/api/v1/kafka-connect/catalog/acme/jdbc/remove/apply", strings.NewReader(applyBody))
	applyRequest.Header.Set("Content-Type", "application/json")
	applyRequest.Header.Set("Idempotency-Key", "connect-plugin-remove-1")
	applyResponse := httptest.NewRecorder()
	server.handleKafkaConnectCatalogPath(applyResponse, applyRequest)
	if applyResponse.Code != http.StatusAccepted {
		t.Fatalf("apply status=%d body=%s", applyResponse.Code, applyResponse.Body.String())
	}
	waitForConnectOperationStatus(t, operations, storage.OperationSucceeded)
	components, err := installer.List(context.Background(), "http://connect:8083")
	if err != nil || len(components) != 0 {
		t.Fatalf("components=%#v err=%v", components, err)
	}
	if len(audits.recorded) != 4 {
		t.Fatalf("audit events=%d", len(audits.recorded))
	}
}

func waitForConnectOperationStatus(t *testing.T, operations *connectOperationStore, wanted storage.OperationStatus) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		operations.mu.Lock()
		status := storage.OperationStatus("")
		for _, record := range operations.records {
			status = record.Status
		}
		operations.mu.Unlock()
		if status == wanted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("operation status=%s, wanted=%s", status, wanted)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
