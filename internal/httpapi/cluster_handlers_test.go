package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestListClustersEndpointReturnsStoredClustersWithoutSecretRefs(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore(storage.Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092,localhost:9094",
		SecretRef:        "postgres:kafka/local",
		TLSEnabled:       true,
		TLSServerName:    "kafka.example.com",
		TLSMinVersion:    "1.3",
		ReadOnly:         true,
		Enabled:          true,
	})
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	if strings.Contains(response.Body.String(), "secret") || strings.Contains(response.Body.String(), "postgres:kafka/local") {
		t.Fatalf("cluster response must not expose secret refs: %s", response.Body.String())
	}
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 1 || body.Clusters[0].BootstrapServers[1] != "localhost:9094" {
		t.Fatalf("unexpected cluster list: %#v", body)
	}
	if body.Clusters[0].TLSServerName != "kafka.example.com" || body.Clusters[0].TLSMinVersion != "1.3" {
		t.Fatalf("TLS policy missing: %#v", body.Clusters[0])
	}
}

func TestListClustersReturnsPersistedCompatibilityState(t *testing.T) {
	store := newFakeClusterStore(storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true})
	probedAt := time.Now().UTC().Add(-10 * time.Minute)
	store.capabilitySnapshots["local"] = storage.ClusterCapabilitySnapshot{ClusterID: "local", ConfiguredKafkaVersion: "4.0.0", Compatible: true,
		Mixed: true, ObservedBrokerCount: 3, ProbedAt: probedAt, ExpiresAt: probedAt.Add(time.Minute), Source: "live"}
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	row := body.Clusters[0]
	if row.KafkaCompatible == nil || !*row.KafkaCompatible || !row.KafkaMixedVersion || row.KafkaObservedBrokers != 3 || !row.KafkaCapabilityStale {
		t.Fatalf("compatibility state not mapped: %#v", row)
	}
}

func TestClusterTLSMaterialsEndpointIsReadOnly(t *testing.T) {
	store := newFakeClusterStore(storage.Cluster{
		ID:               "team-a",
		Name:             "Team A",
		BootstrapServers: "kafka:9092",
		TLSEnabled:       true,
		Enabled:          true,
	})
	store.tlsMaterials = storage.ClusterTLSMaterials{CARef: "team-ca", ClientCertRef: "team-cert", ClientKeyRef: "team-key"}
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/team-a/tls-materials", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "team-ca") || !strings.Contains(response.Body.String(), "team-cert") || !strings.Contains(response.Body.String(), "team-key") {
		t.Fatalf("TLS material response is incomplete: %s", response.Body.String())
	}

	response = httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/clusters/team-a/tls-materials", strings.NewReader(`{"ca_ref":"other"}`))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != "GET" {
		t.Fatalf("PUT status = %d allow = %q", response.Code, response.Header().Get("Allow"))
	}
	if store.tlsMaterials.CARef != "team-ca" {
		t.Fatalf("read-only endpoint changed TLS materials: %#v", store.tlsMaterials)
	}
}

func TestClusterKerberosSettingsEndpointExposesReferencesWithoutCredentials(t *testing.T) {
	cluster := storage.Cluster{ID: "team-a", Name: "Team A", BootstrapServers: "kafka:9092", SASLMechanism: kafka.SASLMechanismGSSAPI, SecretRef: "postgres:kafka/team-a", Enabled: true}
	store := newFakeClusterStore(cluster)
	store.kafkaSecrets[cluster.SecretRef] = storage.KafkaSecret{
		Username: "alice", Password: "secret-value", KerberosService: "kafka", KerberosRealm: "EXAMPLE.COM",
		KerberosConfigRef: "team-config", KerberosAuthType: kafka.KerberosAuthKeytab, KerberosKeytabRef: "team-keytab",
	}
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/team-a/kerberos-settings", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	body := response.Body.String()
	if !strings.Contains(body, "team-config") || !strings.Contains(body, "team-keytab") || !strings.Contains(body, "EXAMPLE.COM") {
		t.Fatalf("Kerberos settings response is incomplete: %s", body)
	}
	if strings.Contains(body, "alice") || strings.Contains(body, "secret-value") || strings.Contains(body, "path") {
		t.Fatalf("Kerberos settings response exposed credentials or paths: %s", body)
	}
}

func TestGetClusterEndpointReturnsNotFoundEnvelope(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Clusters: newFakeClusterStore()}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/missing", nil))

	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNotFound)
	}
	var body ErrorResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if body.Error.Code != "not_found" {
		t.Fatalf("error code = %q, want not_found", body.Error.Code)
	}
}

func TestUpsertClusterEndpointPreservesExistingSecretRef(t *testing.T) {
	mux := http.NewServeMux()
	auditStore := &fakeAuditStore{}
	store := newFakeClusterStore(storage.Cluster{
		ID:               "local",
		Name:             "Old",
		BootstrapServers: "old:9092",
		SecretRef:        "postgres:kafka/local",
		ReadOnly:         true,
		Enabled:          true,
	})
	kafkaReader := &fakeKafkaMetadataReader{}
	New(Options{Clusters: store, Kafka: kafkaReader, Audit: auditStore}).Register(mux)

	body := []byte(`{
		"name":"Local",
		"bootstrap_servers":["localhost:9092"],
		"kafka_version":"4.0.0",
		"tls_enabled":true,
		"tls_server_name":"kafka.example.com",
		"tls_min_version":"1.3",
		"client_id":"kafkamenu-test",
		"rack_id":"rack-a",
		"metadata_refresh_ms":60000,
		"metadata_retry_max":5,
		"metadata_backoff_ms":300,
		"dial_timeout_ms":2000,
		"read_timeout_ms":3000,
		"write_timeout_ms":4000,
		"sasl_mechanism":"scram_sha_512",
		"sasl_credentials":{"username":"alice","password":"top-secret","scram_authz_id":"team-a"},
		"readonly":false,
		"enabled":true
	}`)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/clusters/local", bytes.NewReader(body))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	if store.lastUpsert.SecretRef != "postgres:kafka/local" {
		t.Fatalf("secret ref was not preserved: %#v", store.lastUpsert)
	}
	if store.lastUpsert.BootstrapServers != "localhost:9092" || store.lastUpsert.SASLMechanism != "SCRAM-SHA-512" {
		t.Fatalf("unexpected saved cluster: %#v", store.lastUpsert)
	}
	if store.lastUpsert.TLSServerName != "kafka.example.com" || store.lastUpsert.TLSMinVersion != "1.3" || kafkaReader.lastTestConfig.TLSServerName != "kafka.example.com" || kafkaReader.lastTestConfig.TLSMinVersion != "1.3" {
		t.Fatalf("TLS policy was not preflighted and saved: stored=%#v tested=%#v", store.lastUpsert, kafkaReader.lastTestConfig)
	}
	if store.lastUpsert.ClientID != "kafkamenu-test" || kafkaReader.lastTestConfig.RackID != "rack-a" || kafkaReader.lastTestConfig.MetadataRetryMax != 5 || kafkaReader.lastTestConfig.DialTimeout != 2*time.Second {
		t.Fatalf("connection policy was not preflighted and saved: stored=%#v tested=%#v", store.lastUpsert, kafkaReader.lastTestConfig)
	}
	if kafkaReader.testConnectionCalls != 1 || !kafkaReader.lastTestConfig.TLSEnabled || !kafkaReader.lastTestConfig.TLSRefsOverride {
		t.Fatalf("candidate connection was not tested: calls=%d config=%#v", kafkaReader.testConnectionCalls, kafkaReader.lastTestConfig)
	}
	if kafkaReader.lastCandidateSecret.Username != "alice" || kafkaReader.lastCandidateSecret.Password != "top-secret" || store.lastCredentials == nil || store.lastCredentials.Password != "top-secret" {
		t.Fatal("candidate credentials were not preflighted and persisted")
	}
	if strings.Contains(response.Body.String(), "postgres:kafka/local") {
		t.Fatalf("saved secret ref leaked in response: %s", response.Body.String())
	}
	if len(store.auditEvents) != 1 || store.auditEvents[0].Operation != "cluster.update" || store.auditEvents[0].Capability != "cluster.update" || !store.auditEvents[0].Success {
		t.Fatalf("unexpected audit events: %#v", store.auditEvents)
	}
	if strings.Contains(store.auditEvents[0].RequestJSON, "localhost:9092") || strings.Contains(store.auditEvents[0].RequestJSON, "secret") || strings.Contains(store.auditEvents[0].RequestJSON, "alice") {
		t.Fatalf("cluster audit details exposed sensitive settings: %s", store.auditEvents[0].RequestJSON)
	}
}

func TestUpsertClusterRejectsFailedCandidateWithoutMutation(t *testing.T) {
	store := newFakeClusterStore(storage.Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "kafka:9092",
		ReadOnly:         true,
		Enabled:          true,
	})
	kafkaReader := &fakeKafkaMetadataReader{err: errors.New("EOF\nEOF\nEOF")}
	auditStore := &fakeAuditStore{}
	mux := http.NewServeMux()
	New(Options{Clusters: store, Kafka: kafkaReader, Audit: auditStore}).Register(mux)

	body := []byte(`{
		"name":"Local",
		"bootstrap_servers":["kafka:9092"],
		"kafka_version":"4.0.0",
		"tls_enabled":true,
		"readonly":true,
		"enabled":true,
		"tls_materials":{"ca_ref":"","client_cert_ref":"","client_key_ref":""}
	}`)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/clusters/local", bytes.NewReader(body))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusUnprocessableEntity, response.Body.String())
	}
	if store.lastUpsert.ID != "" || len(store.auditEvents) != 0 {
		t.Fatalf("failed candidate mutated cluster storage: upsert=%#v audit=%#v", store.lastUpsert, store.auditEvents)
	}
	stored, err := store.GetCluster(context.Background(), "local")
	if err != nil || stored.TLSEnabled {
		t.Fatalf("previous cluster configuration changed: cluster=%#v err=%v", stored, err)
	}
	if strings.Contains(response.Body.String(), "EOF") {
		t.Fatalf("candidate failure exposed low-level repeated EOF: %s", response.Body.String())
	}
	if !strings.Contains(response.Body.String(), "PLAINTEXT") || !strings.Contains(response.Body.String(), "Previous configuration was not changed") {
		t.Fatalf("candidate failure is not actionable: %s", response.Body.String())
	}
	if kafkaReader.testConnectionCalls != 1 || !kafkaReader.lastTestConfig.TLSEnabled {
		t.Fatalf("unexpected candidate test: calls=%d config=%#v", kafkaReader.testConnectionCalls, kafkaReader.lastTestConfig)
	}
}

func TestUpsertClusterEndpointRejectsUnsupportedSASLMechanism(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters", bytes.NewReader([]byte(`{
		"id":"invalid-sasl",
		"name":"Invalid SASL",
		"bootstrap_servers":["kafka:9092"],
		"kafka_version":"4.0.0",
		"sasl_mechanism":"PLAINTEXT",
		"readonly":true,
		"enabled":true
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusBadRequest, response.Body.String())
	}
	if store.lastUpsert.ID != "" {
		t.Fatalf("invalid cluster should not be saved: %#v", store.lastUpsert)
	}
	if !strings.Contains(response.Body.String(), "PLAIN") || !strings.Contains(response.Body.String(), "SCRAM-SHA-512") {
		t.Fatalf("response does not list supported mechanisms: %s", response.Body.String())
	}
}

func TestUpsertClusterRequiresExplicitKafkaVersion(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters", bytes.NewReader([]byte(`{
		"id":"missing-version",
		"name":"Missing version",
		"bootstrap_servers":["kafka:9092"],
		"readonly":true,
		"enabled":true
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "kafka_version_required") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if store.lastUpsert.ID != "" {
		t.Fatalf("invalid cluster was persisted: %#v", store.lastUpsert)
	}
}

func TestListClustersReturnsSupportedKafkaVersions(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Clusters: newFakeClusterStore()}).Register(mux)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(body.SupportedKafkaVersions) == 0 || body.SupportedKafkaVersions[0] != kafka.SupportedKafkaVersions()[0] {
		t.Fatalf("supported versions = %#v", body.SupportedKafkaVersions)
	}
}

func TestCreateSASLClusterRequiresWriteOnlyCredentials(t *testing.T) {
	store := newFakeClusterStore()
	kafkaReader := &fakeKafkaMetadataReader{}
	mux := http.NewServeMux()
	New(Options{Clusters: store, Kafka: kafkaReader}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters", bytes.NewReader([]byte(`{
		"id":"missing-credentials",
		"name":"Missing Credentials",
		"bootstrap_servers":["kafka:9092"],
		"kafka_version":"4.0.0",
		"sasl_mechanism":"PLAIN",
		"readonly":true,
		"enabled":true
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "credentials are required") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if store.lastUpsert.ID != "" || kafkaReader.testConnectionCalls != 0 {
		t.Fatalf("invalid request reached preflight/storage: calls=%d cluster=%#v", kafkaReader.testConnectionCalls, store.lastUpsert)
	}
}

func TestUpsertClusterEndpointRequiresClusterManage(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore()
	auditStore := &fakeAuditStore{}
	accessStore := &fakeAccessStore{assignments: []storage.UserGroupAssignment{{
		PrincipalSource: "local",
		PrincipalID:     "local-admin",
		GroupID:         "guest",
	}}}
	New(Options{Clusters: store, Access: accessStore, Audit: auditStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters", bytes.NewReader([]byte(`{
		"id":"denied",
		"name":"Denied",
		"bootstrap_servers":["private-kafka:9092"],
		"kafka_version":"4.0.0",
		"readonly":true,
		"enabled":true
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusForbidden, response.Body.String())
	}
	if store.lastUpsert.ID != "" {
		t.Fatalf("denied cluster should not be saved: %#v", store.lastUpsert)
	}
	if len(auditStore.recorded) != 1 || auditStore.recorded[0].Success {
		t.Fatalf("expected failed audit event: %#v", auditStore.recorded)
	}
	if strings.Contains(auditStore.recorded[0].RequestJSON, "private-kafka:9092") {
		t.Fatalf("denied audit details exposed bootstrap servers: %s", auditStore.recorded[0].RequestJSON)
	}
}

func TestClusterManagementRequiresRootSessionWhenConfigured(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore(storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092"})
	New(Options{Clusters: store, RootSessions: newTestRootSessionManager(t, "secret")}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/clusters/local", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusUnauthorized, response.Body.String())
	}
	if store.deletedID != "" {
		t.Fatalf("cluster was deleted without root session: %q", store.deletedID)
	}
}

func TestDeleteClusterEndpointDeletesStoredCluster(t *testing.T) {
	mux := http.NewServeMux()
	store := newFakeClusterStore(storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092"})
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/clusters/local", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNoContent)
	}
	if store.deletedID != "local" {
		t.Fatalf("deleted id = %q, want local", store.deletedID)
	}
}

func TestSelectClusterEndpointPersistsSessionSelectionAndMarksListRow(t *testing.T) {
	store := newFakeSessionClusterStore(
		storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true},
		storage.Cluster{ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true},
	)
	mux := http.NewServeMux()
	watchers := NewSessionWatcherRegistry()
	watchCtx, unregister := watchers.Register(context.Background(), "development:local:local-admin", "local", "local-admin", "first")
	defer unregister()
	New(Options{Clusters: store, Watchers: watchers}).Register(mux)

	selection := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/second/select", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(selection, request)
	if selection.Code != http.StatusOK {
		t.Fatalf("select status = %d, want %d: %s", selection.Code, http.StatusOK, selection.Body.String())
	}
	if store.sessionClusters["development:local:local-admin"] != "second" || len(store.auditEvents) != 1 || store.auditEvents[0].Operation != "cluster.select" {
		t.Fatalf("unexpected session selection: selections=%#v audit=%#v", store.sessionClusters, store.auditEvents)
	}
	select {
	case <-watchCtx.Done():
	default:
		t.Fatal("select did not cancel the current session watcher")
	}

	list := httptest.NewRecorder()
	mux.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	var body ClusterListResponse
	if err := json.Unmarshal(list.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode cluster list: %v", err)
	}
	for _, cluster := range body.Clusters {
		if cluster.ID == "second" && !cluster.Active {
			t.Fatalf("selected cluster is not marked active for session: %#v", body.Clusters)
		}
	}
}

func TestClusterSelectionIsIndependentAcrossRootSessions(t *testing.T) {
	store := newFakeSessionClusterStore(
		storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true},
		storage.Cluster{ID: "second", Name: "Second", BootstrapServers: "second:9092", Enabled: true},
	)
	mux := http.NewServeMux()
	New(Options{
		Clusters:     store,
		Cluster:      kafka.ClusterConfig{ID: "first", Name: "First"},
		RootSessions: newTestRootSessionManager(t, "secret"),
	}).Register(mux)

	rootA := loginRootCookie(t, mux, "secret")
	rootB := loginRootCookie(t, mux, "secret")
	selectRequest := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/second/select", nil)
	selectRequest.AddCookie(rootA)
	addCSRF(t, mux, selectRequest)
	selection := httptest.NewRecorder()
	mux.ServeHTTP(selection, selectRequest)
	if selection.Code != http.StatusOK {
		t.Fatalf("select status = %d: %s", selection.Code, selection.Body.String())
	}

	if active := activeClusterForRoot(t, mux, rootA); active != "second" {
		t.Fatalf("root session A active cluster = %q, want second", active)
	}
	if active := activeClusterForRoot(t, mux, rootB); active != "first" {
		t.Fatalf("root session B active cluster = %q, want first", active)
	}
	logoutRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/root/session", nil)
	logoutRequest.AddCookie(rootA)
	addCSRF(t, mux, logoutRequest)
	logout := httptest.NewRecorder()
	mux.ServeHTTP(logout, logoutRequest)
	if logout.Code != http.StatusOK || len(store.sessionClusters) != 0 {
		t.Fatalf("logout status=%d selections=%#v body=%s", logout.Code, store.sessionClusters, logout.Body.String())
	}
}

func loginRootCookie(t *testing.T, mux *http.ServeMux, password string) *http.Cookie {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/root/session", strings.NewReader(`{"password":"`+password+`"}`))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("root login status = %d: %s", response.Code, response.Body.String())
	}
	for _, cookie := range response.Result().Cookies() {
		if cookie.Name == identity.RootSessionCookieName {
			return cookie
		}
	}
	t.Fatal("root session cookie was not returned")
	return nil
}

func activeClusterForRoot(t *testing.T, mux *http.ServeMux, rootCookie *http.Cookie) string {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil)
	request.AddCookie(rootCookie)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("cluster list status = %d: %s", response.Code, response.Body.String())
	}
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode cluster list: %v", err)
	}
	for _, cluster := range body.Clusters {
		if cluster.Active {
			return cluster.ID
		}
	}
	return ""
}

func TestSelectClusterEndpointRejectsDisabledCluster(t *testing.T) {
	store := newFakeSessionClusterStore(
		storage.Cluster{ID: "first", Name: "First", BootstrapServers: "first:9092", Enabled: true},
		storage.Cluster{ID: "disabled", Name: "Disabled", BootstrapServers: "disabled:9092", Enabled: false},
	)
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/disabled/select", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || len(store.sessionClusters) != 0 {
		t.Fatalf("status=%d selections=%#v: %s", response.Code, store.sessionClusters, response.Body.String())
	}
}

func TestSelectClusterEndpointRejectsMissingKafkaVersion(t *testing.T) {
	store := newFakeSessionClusterStore()
	store.clusters["legacy"] = storage.Cluster{ID: "legacy", Name: "Legacy", BootstrapServers: "legacy:9092", Enabled: true}
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/clusters/legacy/select", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "kafka_version_required") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if len(store.sessionClusters) != 0 {
		t.Fatalf("invalid cluster was selected: %#v", store.sessionClusters)
	}
}

func TestSessionFallbackSkipsClusterWithoutKafkaVersion(t *testing.T) {
	store := newFakeSessionClusterStore(storage.Cluster{ID: "valid", Name: "Valid", BootstrapServers: "valid:9092", KafkaVersion: "4.0.0", Enabled: true})
	store.clusters["legacy"] = storage.Cluster{ID: "legacy", Name: "Legacy", BootstrapServers: "legacy:9092", Enabled: true}
	store.sessionClusters["development:local:local-admin"] = "legacy"
	mux := http.NewServeMux()
	New(Options{Clusters: store, Cluster: kafka.ClusterConfig{ID: "legacy"}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	for _, cluster := range body.Clusters {
		if cluster.ID == "legacy" && cluster.Active {
			t.Fatalf("legacy cluster remained active: %#v", body.Clusters)
		}
		if cluster.ID == "valid" && !cluster.Active {
			t.Fatalf("valid fallback was not selected: %#v", body.Clusters)
		}
	}
}

func TestDeleteActiveClusterEndpointReturnsConflict(t *testing.T) {
	base := newFakeClusterStore(storage.Cluster{ID: "active", Name: "Active", BootstrapServers: "active:9092", Enabled: true})
	store := &fakeSessionClusterStore{fakeClusterStore: base, sessionClusters: map[string]string{}}
	mux := http.NewServeMux()
	New(Options{Clusters: store, Cluster: kafka.ClusterConfig{ID: "active"}}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/clusters/active", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || base.deletedID != "" {
		t.Fatalf("status=%d deleted=%q: %s", response.Code, base.deletedID, response.Body.String())
	}
}

func TestListClustersWithoutAvailableSessionCluster(t *testing.T) {
	store := newFakeSessionClusterStore()
	mux := http.NewServeMux()
	New(Options{Clusters: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/clusters", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	var body ClusterListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total != 0 || len(body.Clusters) != 0 {
		t.Fatalf("unexpected clusters: %#v", body)
	}
}
