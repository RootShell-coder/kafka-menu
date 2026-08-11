package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakePlatformEndpointStore struct {
	endpoints []storage.PlatformEndpoint
	selected  map[string]string
	secrets   map[string]storage.PlatformCredential
	audits    []storage.AuditEvent
}

func (f *fakePlatformEndpointStore) GetPlatformCredential(_ context.Context, ref string) (storage.PlatformCredential, error) {
	if credential, ok := f.secrets[ref]; ok {
		return credential, nil
	}
	return storage.PlatformCredential{}, storage.ErrNotFound
}

func (f *fakePlatformEndpointStore) SavePlatformEndpointWithAudit(_ context.Context, endpoint storage.PlatformEndpoint, credential *storage.PlatformCredential, clear bool, event storage.AuditEvent) error {
	for index := range f.endpoints {
		if f.endpoints[index].ID != endpoint.ID {
			continue
		}
		if endpoint.CredentialRef == "" {
			endpoint.CredentialRef = f.endpoints[index].CredentialRef
		}
		if clear {
			delete(f.secrets, endpoint.CredentialRef)
			endpoint.CredentialRef = ""
		}
		if credential != nil {
			credential.Ref = storage.LocalPlatformCredentialRef(endpoint.ID)
			endpoint.CredentialRef = credential.Ref
			f.secrets[credential.Ref] = *credential
		}
		f.endpoints[index] = endpoint
		f.audits = append(f.audits, event)
		return nil
	}
	if credential != nil {
		credential.Ref = storage.LocalPlatformCredentialRef(endpoint.ID)
		endpoint.CredentialRef = credential.Ref
		if f.secrets == nil {
			f.secrets = map[string]storage.PlatformCredential{}
		}
		f.secrets[credential.Ref] = *credential
	}
	f.endpoints = append(f.endpoints, endpoint)
	f.audits = append(f.audits, event)
	return nil
}

func (f *fakePlatformEndpointStore) DeletePlatformEndpointWithAudit(_ context.Context, id string, event storage.AuditEvent) error {
	for index, endpoint := range f.endpoints {
		if endpoint.ID != id {
			continue
		}
		delete(f.secrets, endpoint.CredentialRef)
		f.endpoints = append(f.endpoints[:index], f.endpoints[index+1:]...)
		f.audits = append(f.audits, event)
		return nil
	}
	return storage.ErrNotFound
}

func (f *fakePlatformEndpointStore) UpdatePlatformEndpointHealth(_ context.Context, id string, online bool, message string) error {
	for index := range f.endpoints {
		if f.endpoints[index].ID != id {
			continue
		}
		f.endpoints[index].HealthStatus = "offline"
		if online {
			f.endpoints[index].HealthStatus = "online"
		}
		f.endpoints[index].LastError = message
		return nil
	}
	return storage.ErrNotFound
}

func (f *fakePlatformEndpointStore) ListPlatformEndpoints(_ context.Context, clusterID string, kind storage.PlatformEndpointKind) ([]storage.PlatformEndpoint, error) {
	var result []storage.PlatformEndpoint
	for _, endpoint := range f.endpoints {
		if endpoint.ClusterID == clusterID && endpoint.Kind == kind {
			result = append(result, endpoint)
		}
	}
	return result, nil
}

func (f *fakePlatformEndpointStore) GetPlatformEndpoint(_ context.Context, id string) (storage.PlatformEndpoint, error) {
	for _, endpoint := range f.endpoints {
		if endpoint.ID == id {
			return endpoint, nil
		}
	}
	return storage.PlatformEndpoint{}, storage.ErrNotFound
}

func (f *fakePlatformEndpointStore) GetSessionPlatformEndpoint(_ context.Context, sessionID, clusterID string, kind storage.PlatformEndpointKind) (storage.PlatformEndpoint, error) {
	if id := f.selected[sessionID+":"+clusterID+":"+string(kind)]; id != "" {
		return f.GetPlatformEndpoint(context.Background(), id)
	}
	for _, endpoint := range f.endpoints {
		if endpoint.ClusterID == clusterID && endpoint.Kind == kind && endpoint.Default && endpoint.Enabled {
			return endpoint, nil
		}
	}
	return storage.PlatformEndpoint{}, storage.ErrNotFound
}

func (f *fakePlatformEndpointStore) SelectSessionPlatformEndpointWithAudit(_ context.Context, sessionID, clusterID string, kind storage.PlatformEndpointKind, endpointID string, _ storage.AuditEvent) error {
	endpoint, err := f.GetPlatformEndpoint(context.Background(), endpointID)
	if err != nil || endpoint.ClusterID != clusterID || endpoint.Kind != kind || !endpoint.Enabled {
		return storage.ErrNotFound
	}
	f.selected[sessionID+":"+clusterID+":"+string(kind)] = endpointID
	return nil
}

func TestSessionKSQLDBEndpointControlsURLTimeoutAndLimits(t *testing.T) {
	primary := testKSQLPlatformEndpoint("primary", "http://ksql-primary:8088", true, 10*time.Second, 500, 8<<20)
	analytics := testKSQLPlatformEndpoint("analytics", "http://ksql-analytics:8088", false, 3*time.Second, 25, 1<<20)
	analytics.CredentialRef = storage.LocalPlatformCredentialRef(analytics.ID)
	credential := storage.PlatformCredential{Ref: analytics.CredentialRef, AuthType: "bearer", BearerToken: "write-only-token"}
	store := &fakePlatformEndpointStore{
		endpoints: []storage.PlatformEndpoint{primary, analytics}, selected: map[string]string{},
		secrets: map[string]storage.PlatformCredential{credential.Ref: credential},
	}
	principalA := accessPrincipal{Source: "local-root", ID: "root", SessionID: "session-a"}
	principalB := accessPrincipal{Source: "local-root", ID: "root", SessionID: "session-b"}
	store.selected[clusterSelectionSessionID(principalA)+":local:ksqldb"] = analytics.ID
	server := New(Options{Cluster: kafka.ClusterConfig{ID: "local", Name: "Local"}, PlatformEndpoints: store, RequestLimit: 20 * time.Second})

	load := func(principal accessPrincipal) activeClusterConfig {
		ctx := context.WithValue(context.Background(), principalContextKey{}, principal)
		active, err := server.loadActiveCluster(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return active
	}
	activeA, activeB := load(principalA), load(principalB)
	if activeA.KSQLDBURL != analytics.URL || activeA.KSQLEndpoint.ID != analytics.ID || activeB.KSQLDBURL != primary.URL {
		t.Fatalf("session endpoints: a=%#v b=%#v", activeA.KSQLEndpoint, activeB.KSQLEndpoint)
	}
	ctx := activeClusterContext(context.Background(), activeA)
	if config := server.ksqlConfig(ctx); config.Timeout != analytics.RequestTimeout || config.URL != analytics.URL || config.BearerToken != credential.BearerToken {
		t.Fatalf("ksql config=%#v", config)
	}
	limits := server.queryLimits(ctx, ksqlQueryRequest{RowLimit: 100, ByteLimit: 4 << 20})
	if limits.Rows != analytics.RowLimit || limits.Bytes != analytics.ByteLimit {
		t.Fatalf("endpoint limits=%#v", limits)
	}
}

func TestPlatformEndpointListRedactsConfigurationAndSelectsPerSession(t *testing.T) {
	primary := testKSQLPlatformEndpoint("primary", "http://secret-host:8088", true, 10*time.Second, 500, 8<<20)
	primary.CredentialRef = "postgres:platform/secret"
	analytics := testKSQLPlatformEndpoint("analytics", "http://analytics:8088", false, 3*time.Second, 25, 1<<20)
	store := &fakePlatformEndpointStore{endpoints: []storage.PlatformEndpoint{primary, analytics}, selected: map[string]string{}}
	server := New(Options{Cluster: kafka.ClusterConfig{ID: "local", Name: "Local"}, PlatformEndpoints: store})
	principal := accessPrincipal{Source: "local-root", ID: "root", SessionID: "session-a"}
	active := activeClusterConfig{Kafka: kafka.ClusterConfig{ID: "local", Name: "Local"}, KSQLEndpoint: primary, KSQLDBURL: primary.URL}
	ctx := activeClusterContext(context.WithValue(context.Background(), principalContextKey{}, principal), active)

	listRequest := httptest.NewRequest(http.MethodGet, "/api/v1/platform/endpoints?kind=ksqldb", nil).WithContext(ctx)
	list := httptest.NewRecorder()
	server.handlePlatformEndpoints(list, listRequest)
	if list.Code != http.StatusOK || strings.Contains(list.Body.String(), "secret-host") || strings.Contains(list.Body.String(), "platform/secret") {
		t.Fatalf("unsafe endpoint list: status=%d body=%s", list.Code, list.Body.String())
	}

	selectRequest := httptest.NewRequest(http.MethodPost, "/api/v1/platform/endpoints/analytics/select", nil).WithContext(ctx)
	selected := httptest.NewRecorder()
	server.handlePlatformEndpointPath(selected, selectRequest)
	key := clusterSelectionSessionID(principal) + ":local:ksqldb"
	if selected.Code != http.StatusOK || store.selected[key] != analytics.ID {
		t.Fatalf("select status=%d selected=%q body=%s", selected.Code, store.selected[key], selected.Body.String())
	}
}

func TestPlatformEndpointMutationKeepsCredentialsWriteOnly(t *testing.T) {
	store := &fakePlatformEndpointStore{selected: map[string]string{}, secrets: map[string]storage.PlatformCredential{}}
	server := New(Options{Cluster: kafka.ClusterConfig{ID: "local", Name: "Local"}, PlatformEndpoints: store})
	created := httptest.NewRecorder()
	server.handlePlatformEndpoints(created, jsonRequest("/api/v1/platform/endpoints", map[string]any{
		"kind": "ksqldb", "name": "Secured", "url": "https://ksql.example.test",
		"credential": map[string]any{"auth_type": "basic", "username": "operator", "password": "do-not-return"},
	}))
	if created.Code != http.StatusCreated || len(store.endpoints) != 1 || len(store.secrets) != 1 {
		t.Fatalf("create status=%d endpoints=%d secrets=%d body=%s", created.Code, len(store.endpoints), len(store.secrets), created.Body.String())
	}
	if strings.Contains(created.Body.String(), "ksql.example") || strings.Contains(created.Body.String(), "operator") || strings.Contains(created.Body.String(), "do-not-return") {
		t.Fatalf("create response exposed endpoint configuration: %s", created.Body.String())
	}
	encodedAudit, _ := json.Marshal(store.audits)
	if strings.Contains(string(encodedAudit), "ksql.example") || strings.Contains(string(encodedAudit), "operator") || strings.Contains(string(encodedAudit), "do-not-return") {
		t.Fatalf("audit exposed endpoint configuration: %s", encodedAudit)
	}

	endpoint := store.endpoints[0]
	updated := httptest.NewRecorder()
	updateRequest := jsonRequest("/api/v1/platform/endpoints/"+endpoint.ID, map[string]any{
		"kind": "ksqldb", "name": "Secured renamed", "clear_credential": true,
	})
	updateRequest.Method = http.MethodPut
	server.handlePlatformEndpointPath(updated, updateRequest)
	if updated.Code != http.StatusOK || store.endpoints[0].CredentialRef != "" || len(store.secrets) != 0 {
		t.Fatalf("clear status=%d endpoint=%#v secrets=%d", updated.Code, store.endpoints[0], len(store.secrets))
	}
	if store.endpoints[0].URL != "https://ksql.example.test" {
		t.Fatalf("write-only URL was not preserved: %q", store.endpoints[0].URL)
	}

	rejectedDelete := httptest.NewRecorder()
	deleteRequest := jsonRequest("/api/v1/platform/endpoints/"+endpoint.ID, map[string]any{"confirmation": "wrong"})
	deleteRequest.Method = http.MethodDelete
	server.handlePlatformEndpointPath(rejectedDelete, deleteRequest)
	if rejectedDelete.Code != http.StatusBadRequest || len(store.endpoints) != 1 {
		t.Fatalf("mismatched delete status=%d endpoints=%d", rejectedDelete.Code, len(store.endpoints))
	}

	deleted := httptest.NewRecorder()
	deleteRequest = jsonRequest("/api/v1/platform/endpoints/"+endpoint.ID, map[string]any{"confirmation": "Secured renamed"})
	deleteRequest.Method = http.MethodDelete
	server.handlePlatformEndpointPath(deleted, deleteRequest)
	if deleted.Code != http.StatusNoContent || len(store.endpoints) != 0 {
		t.Fatalf("delete status=%d endpoints=%d body=%s", deleted.Code, len(store.endpoints), deleted.Body.String())
	}
}

func TestPlatformEndpointMutationRejectsCredentialsInURL(t *testing.T) {
	store := &fakePlatformEndpointStore{selected: map[string]string{}, secrets: map[string]storage.PlatformCredential{}}
	server := New(Options{Cluster: kafka.ClusterConfig{ID: "local", Name: "Local"}, PlatformEndpoints: store})
	response := httptest.NewRecorder()
	server.handlePlatformEndpoints(response, jsonRequest("/api/v1/platform/endpoints", map[string]any{
		"kind": "ksqldb", "name": "Unsafe", "url": "https://user:password@ksql.example.test",
	}))
	if response.Code != http.StatusBadRequest || len(store.endpoints) != 0 {
		t.Fatalf("unsafe URL status=%d endpoints=%d body=%s", response.Code, len(store.endpoints), response.Body.String())
	}
}

func testKSQLPlatformEndpoint(id, url string, defaultEndpoint bool, timeout time.Duration, rows int, bytes int64) storage.PlatformEndpoint {
	return storage.PlatformEndpoint{
		ID: id, ClusterID: "local", Kind: storage.PlatformKSQLDB, Name: strings.ToUpper(id), URL: url,
		Enabled: true, Default: defaultEndpoint, RequestTimeout: timeout, RowLimit: rows, ByteLimit: bytes, HealthStatus: "online",
	}
}
