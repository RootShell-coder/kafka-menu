package httpapi

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestWatchMetadataStreamsSnapshotEvent(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{
		Version: "test",
		Kafka: &fakeKafkaMetadataReader{
			info: kafka.ClusterInfo{
				ClusterName:  "Test Kafka",
				ControllerID: 1,
				Brokers:      []kafka.Broker{{ID: 1}},
				Topics: []kafka.TopicSummary{{
					Name:              "orders",
					PartitionCount:    3,
					ReplicationFactor: 2,
				}},
			},
			topics: []kafka.TopicSummary{{
				Name:              "orders",
				PartitionCount:    3,
				ReplicationFactor: 2,
				Configs:           map[string]string{"cleanup.policy": "delete"},
			}},
		},
		Cluster: kafka.ClusterConfig{
			ID:               "test",
			Name:             "Test Kafka",
			BootstrapServers: []string{"kafka:9092"},
			ReadOnly:         true,
		},
	}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/watch/metadata?once=true", nil)

	mux.ServeHTTP(response, request)

	assertSSE(t, response, "metadata_snapshot")
	if !strings.Contains(response.Body.String(), `"orders"`) {
		t.Fatalf("metadata snapshot should contain topic name, body: %s", response.Body.String())
	}
}

func TestWatchAuditStreamsTailEvent(t *testing.T) {
	mux := http.NewServeMux()
	store := &fakeAuditStore{events: []storage.AuditEvent{{
		Timestamp:   time.Date(2026, 7, 9, 12, 0, 0, 0, time.UTC),
		ClusterName: "Test Kafka",
		Operation:   "topic.describe",
		TargetType:  "topic",
		TargetName:  "orders",
		Success:     true,
	}}}
	New(Options{Audit: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/watch/audit?limit=5&once=1", nil)

	mux.ServeHTTP(response, request)

	assertSSE(t, response, "audit_tail")
	if store.lastLimit != 5 {
		t.Fatalf("limit = %d, want 5", store.lastLimit)
	}
	body := response.Body.String()
	if !strings.Contains(body, `"topic.describe"`) || !strings.Contains(body, `"topic:orders"`) {
		t.Fatalf("audit tail should contain sanitized event row, body: %s", body)
	}
}

func TestWatchOperationsStreamsEmptyProgressEvent(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/watch/operations?once=true", nil)

	mux.ServeHTTP(response, request)

	assertSSE(t, response, "operation_progress")
	if !strings.Contains(response.Body.String(), `"operations":[]`) {
		t.Fatalf("operation progress should start with empty operation list, body: %s", response.Body.String())
	}
}

func TestWatcherSelectionDetectsSharedSessionChange(t *testing.T) {
	store := newFakeSessionClusterStore(
		storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true},
		storage.Cluster{ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true},
	)
	store.sessionClusters["development:local:local-admin"] = "first"
	server := New(Options{Clusters: store, Cluster: kafka.ClusterConfig{ID: "first", Name: "First"}})
	principal := accessPrincipal{Source: "local", ID: "local-admin"}
	ctx := requestWithPrincipal(httptest.NewRequest(http.MethodGet, "/", nil), principal).Context()
	ctx = activeClusterContext(ctx, activeClusterConfigFromStorage(store.fakeClusterStore.clusters["first"], time.Second))
	if reason := server.watcherSelectionInvalidation(ctx); reason != "" {
		t.Fatal("unchanged shared selection was treated as invalid")
	}
	store.sessionClusters["development:local:local-admin"] = "second"
	if reason := server.watcherSelectionInvalidation(ctx); reason != WatchInvalidationSelectionChanged {
		t.Fatalf("changed shared selection reason = %q", reason)
	}
}

func TestWatcherWritesInvalidationEventBeforeClosing(t *testing.T) {
	watchers := NewSessionWatcherRegistry()
	server := New(Options{Watchers: watchers, Cluster: kafka.ClusterConfig{ID: "first", Name: "First"}})
	request := requestWithPrincipal(
		httptest.NewRequest(http.MethodGet, "/api/v1/watch/metadata", nil),
		accessPrincipal{Source: "local", ID: "local-admin"},
	)
	request = request.WithContext(activeClusterContext(request.Context(), activeClusterConfig{Kafka: kafka.ClusterConfig{ID: "first", Name: "First"}}))
	writer := newSSETestWriter()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.streamSSE(writer, request, "test_snapshot", func(context.Context) any {
			return map[string]string{"state": "ready"}
		})
	}()

	<-writer.flushed
	watchers.CancelSession("development:local:local-admin")
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("invalidated watcher did not close")
	}
	body := writer.String()
	if !strings.Contains(body, "event: session_context_invalidated") || !strings.Contains(body, `"reason":"selection_changed"`) {
		t.Fatalf("missing invalidation event: %s", body)
	}
}

type sseTestWriter struct {
	mu      sync.Mutex
	header  http.Header
	body    bytes.Buffer
	flushed chan struct{}
	once    sync.Once
}

func newSSETestWriter() *sseTestWriter {
	return &sseTestWriter{header: make(http.Header), flushed: make(chan struct{})}
}

func (w *sseTestWriter) Header() http.Header { return w.header }
func (w *sseTestWriter) WriteHeader(int)     {}
func (w *sseTestWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.body.Write(data)
}
func (w *sseTestWriter) Flush() { w.once.Do(func() { close(w.flushed) }) }
func (w *sseTestWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.body.String()
}

func assertSSE(t *testing.T, response *httptest.ResponseRecorder, event string) {
	t.Helper()
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	contentType := response.Header().Get("Content-Type")
	if !strings.HasPrefix(contentType, "text/event-stream") {
		t.Fatalf("content type = %q, want text/event-stream", contentType)
	}
	if !strings.Contains(response.Body.String(), "event: "+event) {
		t.Fatalf("missing %s event in body: %s", event, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "data: ") {
		t.Fatalf("missing SSE data line in body: %s", response.Body.String())
	}
}
