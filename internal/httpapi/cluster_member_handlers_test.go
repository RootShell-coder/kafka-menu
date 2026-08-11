package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestClusterMemberLifecycleUsesRegisteredPrincipalAndAudit(t *testing.T) {
	clusters := newFakeClusterStore(storage.Cluster{ID: "team-a", Name: "Team A", BootstrapServers: "kafka:9092", Enabled: true})
	accessStore := &fakeAccessStore{principals: []storage.IdentityPrincipal{{Source: "oidc:https://issuer.example", ID: "user-1", Username: "alice"}}}
	mux := http.NewServeMux()
	watchers := NewSessionWatcherRegistry()
	watchCtx, unregister := watchers.Register(context.Background(), "oidc:session-1", "oidc:https://issuer.example", "user-1", "team-a")
	defer unregister()
	New(Options{Clusters: clusters, Access: accessStore, ClusterAssignmentMutations: accessStore, Watchers: watchers}).Register(mux)

	body := []byte(`{"principal_source":"oidc:https://issuer.example","principal_id":"user-1"}`)
	assign := httptest.NewRequest(http.MethodPut, "/api/v1/clusters/team-a/members", bytes.NewReader(body))
	addCSRF(t, mux, assign)
	assignResponse := httptest.NewRecorder()
	mux.ServeHTTP(assignResponse, assign)
	if assignResponse.Code != http.StatusNoContent {
		t.Fatalf("assign status = %d: %s", assignResponse.Code, assignResponse.Body.String())
	}

	listResponse := httptest.NewRecorder()
	mux.ServeHTTP(listResponse, httptest.NewRequest(http.MethodGet, "/api/v1/clusters/team-a/members", nil))
	var list clusterMemberListResponse
	if err := json.Unmarshal(listResponse.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode members: %v", err)
	}
	if list.Total != 1 || list.Members[0].Username != "alice" {
		t.Fatalf("unexpected members: %#v", list)
	}

	remove := httptest.NewRequest(http.MethodDelete, "/api/v1/clusters/team-a/members", bytes.NewReader(body))
	addCSRF(t, mux, remove)
	removeResponse := httptest.NewRecorder()
	mux.ServeHTTP(removeResponse, remove)
	if removeResponse.Code != http.StatusNoContent || len(accessStore.clusterAssignments) != 0 {
		t.Fatalf("remove status=%d assignments=%#v", removeResponse.Code, accessStore.clusterAssignments)
	}
	if len(accessStore.auditEvents) != 2 || accessStore.auditEvents[0].Operation != "cluster.member.assign" || accessStore.auditEvents[1].Operation != "cluster.member.remove" {
		t.Fatalf("unexpected member audit: %#v", accessStore.auditEvents)
	}
	select {
	case <-watchCtx.Done():
	default:
		t.Fatal("member removal did not cancel the affected principal watcher")
	}
}
