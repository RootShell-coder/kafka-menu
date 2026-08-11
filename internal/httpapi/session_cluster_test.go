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
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestSessionClusterAvailabilityRequiresAssignmentForUser(t *testing.T) {
	principal := accessPrincipal{Source: "oidc:https://issuer.example", ID: "user-1", SessionID: "session-1"}
	clusters := newFakeClusterStore(
		storage.Cluster{ID: "assigned", Name: "Assigned", BootstrapServers: "assigned:9092", Enabled: true},
		storage.Cluster{ID: "hidden", Name: "Hidden", BootstrapServers: "hidden:9092", Enabled: true},
	)
	accessStore := &fakeAccessStore{
		assignments:        []storage.UserGroupAssignment{{PrincipalSource: principal.Source, PrincipalID: principal.ID, GroupID: "user"}},
		clusterAssignments: []storage.ClusterUserAssignment{{PrincipalSource: principal.Source, PrincipalID: principal.ID, ClusterID: "assigned"}},
	}
	server := New(Options{Clusters: clusters, Access: accessStore})
	ctx := context.WithValue(context.Background(), principalContextKey{}, principal)

	assigned, err := server.clusterAvailableToPrincipal(ctx, principal, "assigned")
	if err != nil || !assigned {
		t.Fatalf("assigned cluster unavailable: assigned=%v err=%v", assigned, err)
	}
	hidden, err := server.clusterAvailableToPrincipal(ctx, principal, "hidden")
	if err != nil || hidden {
		t.Fatalf("hidden cluster leaked: available=%v err=%v", hidden, err)
	}
	fallback, err := server.firstAvailableCluster(ctx, principal)
	if err != nil || fallback.ID != "assigned" {
		t.Fatalf("available fallback=%#v err=%v", fallback, err)
	}
}

func TestSessionWithoutClusterAssignmentGetsSafeEmptyContext(t *testing.T) {
	principal := accessPrincipal{Source: "oidc:https://issuer.example", ID: "user-2", SessionID: "session-2"}
	clusters := newFakeSessionClusterStore(storage.Cluster{ID: "hidden", Name: "Hidden", BootstrapServers: "hidden:9092", Enabled: true})
	accessStore := &fakeAccessStore{assignments: []storage.UserGroupAssignment{{PrincipalSource: principal.Source, PrincipalID: principal.ID, GroupID: "guest"}}}
	server := New(Options{Clusters: clusters, Access: accessStore})
	ctx := context.WithValue(context.Background(), principalContextKey{}, principal)

	selected, err := server.loadActiveCluster(ctx)
	if err != nil {
		t.Fatalf("load empty session context: %v", err)
	}
	if selected.Kafka.ID != "" || selected.Kafka.Name != "No cluster assigned" || !selected.Kafka.ReadOnly {
		t.Fatalf("unsafe empty session context: %#v", selected)
	}
}

func TestPlatformEndpointsFollowEachSessionCluster(t *testing.T) {
	first := storage.Cluster{
		ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true,
	}
	second := storage.Cluster{
		ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true,
	}
	firstSchema, firstKSQL, firstConnect := "http://schema-first:8081", "http://ksql-first:8088", "http://connect-first:8083"
	secondSchema, secondKSQL, secondConnect := "http://schema-second:8081", "http://ksql-second:8088", "http://connect-second:8083"
	store := newFakeSessionClusterStore(first, second)
	platforms := sessionPlatformEndpoints(
		sessionEndpoint(first.ID, storage.PlatformSchemaRegistry, firstSchema), sessionEndpoint(first.ID, storage.PlatformKSQLDB, firstKSQL), sessionEndpoint(first.ID, storage.PlatformKafkaConnect, firstConnect),
		sessionEndpoint(second.ID, storage.PlatformSchemaRegistry, secondSchema), sessionEndpoint(second.ID, storage.PlatformKSQLDB, secondKSQL), sessionEndpoint(second.ID, storage.PlatformKafkaConnect, secondConnect),
	)
	principalA := accessPrincipal{Source: "local-root", ID: "root", SessionID: "session-a"}
	principalB := accessPrincipal{Source: "local-root", ID: "root", SessionID: "session-b"}
	store.sessionClusters[clusterSelectionSessionID(principalA)] = first.ID
	store.sessionClusters[clusterSelectionSessionID(principalB)] = second.ID
	server := New(Options{
		Clusters: store, PlatformEndpoints: platforms,
		SchemaRegistryURL: "http://global-schema-must-not-be-used:8081",
		KSQLDBURL:         "http://global-ksql-must-not-be-used:8088",
		KafkaConnectURL:   "http://global-connect-must-not-be-used:8083",
	})

	assertEndpoints := func(principal accessPrincipal, wantSchema, wantKSQL, wantConnect string) {
		t.Helper()
		ctx := context.WithValue(context.Background(), principalContextKey{}, principal)
		active, err := server.loadActiveCluster(ctx)
		if err != nil {
			t.Fatalf("load active cluster for %s: %v", principal.SessionID, err)
		}
		ctx = activeClusterContext(ctx, active)
		if got := server.schemaConfig(ctx).URL; got != wantSchema {
			t.Errorf("session %s Schema Registry URL = %q, want %q", principal.SessionID, got, wantSchema)
		}
		if got := server.ksqlConfig(ctx).URL; got != wantKSQL {
			t.Errorf("session %s ksqlDB URL = %q, want %q", principal.SessionID, got, wantKSQL)
		}
		if got := server.connectConfig(ctx).URL; got != wantConnect {
			t.Errorf("session %s Kafka Connect URL = %q, want %q", principal.SessionID, got, wantConnect)
		}
	}

	assertEndpoints(principalA, firstSchema, firstKSQL, firstConnect)
	assertEndpoints(principalB, secondSchema, secondKSQL, secondConnect)
}

func TestSchemaRegistryHandlerIsIsolatedAcrossRootSessions(t *testing.T) {
	first := storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true}
	second := storage.Cluster{ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true}
	firstURL, secondURL := "http://schema-first:8081", "http://schema-second:8081"
	store := newFakeSessionClusterStore(first, second)
	platforms := sessionPlatformEndpoints(sessionEndpoint(first.ID, storage.PlatformSchemaRegistry, firstURL), sessionEndpoint(second.ID, storage.PlatformSchemaRegistry, secondURL))
	reader := &fakeSchemaRegistryReader{subjects: []schemaregistry.Subject{{Name: "orders-value"}}}
	mux := http.NewServeMux()
	New(Options{
		Clusters: store, PlatformEndpoints: platforms, SchemaRegistry: reader, SchemaRegistryURL: "http://global-must-not-be-used:8081",
		Cluster: kafka.ClusterConfig{ID: first.ID, Name: first.Name}, RootSessions: newTestRootSessionManager(t, "secret"),
	}).Register(mux)
	rootA := loginRootCookie(t, mux, "secret")
	rootB := loginRootCookie(t, mux, "secret")
	selectRequest := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/second/select", nil)
	selectRequest.AddCookie(rootA)
	addCSRF(t, mux, selectRequest)
	selection := httptest.NewRecorder()
	mux.ServeHTTP(selection, selectRequest)
	if selection.Code != http.StatusOK {
		t.Fatalf("select second cluster: status=%d body=%s", selection.Code, selection.Body.String())
	}
	for _, cookie := range []*http.Cookie{rootA, rootB} {
		request := httptest.NewRequest(http.MethodGet, "/api/v1/schema-registry/subjects?page_size=25", nil)
		request.AddCookie(cookie)
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("list session schemas: status=%d body=%s", response.Code, response.Body.String())
		}
	}
	want := []string{secondURL, firstURL}
	if len(reader.configURLs) != len(want) || reader.configURLs[0] != want[0] || reader.configURLs[1] != want[1] {
		t.Fatalf("session Schema Registry URLs = %#v, want %#v", reader.configURLs, want)
	}
}

func TestSchemaRegistryStateAndMutationsAreIsolatedAcrossRootSessions(t *testing.T) {
	first := storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true}
	second := storage.Cluster{ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true}
	firstURL, secondURL := "http://schema-first:8081", "http://schema-second:8081"
	store := newFakeSessionClusterStore(first, second)
	firstEndpoint := sessionEndpoint(first.ID, storage.PlatformSchemaRegistry, firstURL)
	firstEndpoint.CredentialRef = storage.LocalPlatformCredentialRef(firstEndpoint.ID)
	secondEndpoint := sessionEndpoint(second.ID, storage.PlatformSchemaRegistry, secondURL)
	secondEndpoint.CredentialRef = storage.LocalPlatformCredentialRef(secondEndpoint.ID)
	platforms := sessionPlatformEndpoints(firstEndpoint, secondEndpoint)
	platforms.secrets = map[string]storage.PlatformCredential{
		firstEndpoint.CredentialRef:  {Ref: firstEndpoint.CredentialRef, AuthType: "basic", Username: "session-a-user", Password: "fixture-a"},
		secondEndpoint.CredentialRef: {Ref: secondEndpoint.CredentialRef, AuthType: "basic", Username: "session-b-user", Password: "fixture-b"},
	}
	reader := &sessionSchemaRegistryReader{
		fakeSchemaRegistryReader: &fakeSchemaRegistryReader{},
		subjectsByURL: map[string][]schemaregistry.Subject{
			firstURL:  {{Name: "first-value"}},
			secondURL: {{Name: "second-value"}},
		},
		capabilitiesByURL: map[string]schemaregistry.Capabilities{
			firstURL:  {SchemaTypes: []string{"AVRO"}},
			secondURL: {SchemaTypes: []string{"PROTOBUF"}, MetadataAdvertised: true},
		},
	}
	mux := http.NewServeMux()
	New(Options{
		Clusters: store, PlatformEndpoints: platforms, SchemaRegistry: reader, SchemaRegistryURL: "http://global-must-not-be-used:8081",
		Cluster: kafka.ClusterConfig{ID: first.ID, Name: first.Name}, RootSessions: newTestRootSessionManager(t, "secret"), Audit: &fakeAuditStore{},
	}).Register(mux)
	rootA := loginRootCookie(t, mux, "secret")
	rootB := loginRootCookie(t, mux, "secret")
	selectRequest := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/second/select", nil)
	selectRequest.AddCookie(rootA)
	addCSRF(t, mux, selectRequest)
	selection := httptest.NewRecorder()
	mux.ServeHTTP(selection, selectRequest)
	if selection.Code != http.StatusOK {
		t.Fatalf("select second cluster: status=%d body=%s", selection.Code, selection.Body.String())
	}

	request := func(cookie *http.Cookie, method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.AddCookie(cookie)
		if method != http.MethodGet {
			addCSRF(t, mux, req)
		}
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, req)
		return response
	}
	assertSubject := func(cookie *http.Cookie, want string) string {
		t.Helper()
		response := request(cookie, http.MethodGet, "/api/v1/schema-registry/subjects?page_size=25", "")
		var body SchemaSubjectsResponse
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &body) != nil || len(body.Subjects) != 1 || body.Subjects[0].Name != want {
			t.Fatalf("session subject: status=%d body=%s want=%s", response.Code, response.Body.String(), want)
		}
		return response.Body.String()
	}
	firstBody := assertSubject(rootB, "first-value")
	secondBody := assertSubject(rootA, "second-value")
	if strings.Contains(firstBody+secondBody, "session-a-user") || strings.Contains(firstBody+secondBody, "session-b-user") || strings.Contains(firstBody+secondBody, "fixture-") {
		t.Fatal("Schema Registry credentials leaked into session response")
	}
	if len(reader.configs) < 2 || reader.configs[0].Username != "session-a-user" || reader.configs[0].Password != "fixture-a" || reader.configs[1].Username != "session-b-user" || reader.configs[1].Password != "fixture-b" {
		t.Fatal("Schema Registry credentials crossed sessions")
	}

	capabilityA := request(rootA, http.MethodGet, "/api/v1/schema-registry/capabilities", "")
	capabilityB := request(rootB, http.MethodGet, "/api/v1/schema-registry/capabilities", "")
	var capsA, capsB SchemaCapabilitiesResponse
	if json.Unmarshal(capabilityA.Body.Bytes(), &capsA) != nil || json.Unmarshal(capabilityB.Body.Bytes(), &capsB) != nil || !capsA.MetadataAdvertised || capsB.MetadataAdvertised || capsA.SchemaTypes[0] != "PROTOBUF" || capsB.SchemaTypes[0] != "AVRO" {
		t.Fatalf("capability state crossed sessions: A=%s B=%s", capabilityA.Body.String(), capabilityB.Body.String())
	}

	schema := `{"type":"record","name":"Order","fields":[]}`
	previewResponse := request(rootA, http.MethodPost, "/api/v1/schema-registry/subjects/session-value/versions/preview", `{"schema_type":"AVRO","schema":`+jsonString(schema)+`}`)
	var preview SchemaPreviewResponse
	if previewResponse.Code != http.StatusOK || json.Unmarshal(previewResponse.Body.Bytes(), &preview) != nil || preview.PreviewToken == "" {
		t.Fatalf("session preview: status=%d body=%s", previewResponse.Code, previewResponse.Body.String())
	}
	registerBody := `{"schema_type":"AVRO","schema":` + jsonString(schema) + `,"preview_token":"` + preview.PreviewToken + `","confirmation":"REGISTER session-value"}`
	crossSession := request(rootB, http.MethodPost, "/api/v1/schema-registry/subjects/session-value/versions", registerBody)
	if crossSession.Code != http.StatusBadRequest || len(reader.registerURLs) != 0 {
		t.Fatalf("preview token crossed sessions: status=%d body=%s calls=%#v", crossSession.Code, crossSession.Body.String(), reader.registerURLs)
	}
	registered := request(rootA, http.MethodPost, "/api/v1/schema-registry/subjects/session-value/versions", registerBody)
	if registered.Code != http.StatusOK || len(reader.registerURLs) != 1 || reader.registerURLs[0] != secondURL {
		t.Fatalf("session mutation endpoint: status=%d body=%s URLs=%#v", registered.Code, registered.Body.String(), reader.registerURLs)
	}
}

func sessionEndpoint(clusterID string, kind storage.PlatformEndpointKind, url string) storage.PlatformEndpoint {
	return storage.PlatformEndpoint{
		ID: clusterID + ":" + string(kind), ClusterID: clusterID, Kind: kind, Name: "Default", URL: url,
		Enabled: true, Default: true, RequestTimeout: 10 * time.Second, RowLimit: 500, ByteLimit: 32 << 20,
	}
}

func sessionPlatformEndpoints(endpoints ...storage.PlatformEndpoint) *fakePlatformEndpointStore {
	return &fakePlatformEndpointStore{endpoints: endpoints, selected: map[string]string{}, secrets: map[string]storage.PlatformCredential{}}
}

type sessionSchemaRegistryReader struct {
	*fakeSchemaRegistryReader
	subjectsByURL     map[string][]schemaregistry.Subject
	capabilitiesByURL map[string]schemaregistry.Capabilities
	registerURLs      []string
	configs           []schemaregistry.Config
}

func (f *sessionSchemaRegistryReader) ListSubjects(_ context.Context, cfg schemaregistry.Config) ([]schemaregistry.Subject, error) {
	f.configs = append(f.configs, cfg)
	return append([]schemaregistry.Subject(nil), f.subjectsByURL[cfg.URL]...), nil
}

func (f *sessionSchemaRegistryReader) DiscoverCapabilities(_ context.Context, cfg schemaregistry.Config) (schemaregistry.Capabilities, error) {
	return f.capabilitiesByURL[cfg.URL], nil
}

func (f *sessionSchemaRegistryReader) RegisterSchema(_ context.Context, cfg schemaregistry.Config, request schemaregistry.RegisterSchemaRequest) (schemaregistry.RegisterSchemaResult, error) {
	f.registerURLs = append(f.registerURLs, cfg.URL)
	return schemaregistry.RegisterSchemaResult{ID: 42}, nil
}
