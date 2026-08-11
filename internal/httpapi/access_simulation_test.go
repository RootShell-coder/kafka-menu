package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAccessSimulationExplainsExactRoleSetBinding(t *testing.T) {
	store := &fakeAccessStore{
		principals:  []storage.IdentityPrincipal{{Source: "oidc:keycloak", ID: "alice", Email: "alice@example.test"}},
		roles:       []storage.AccessRole{{ID: "orders-producer", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}}},
		groups:      []storage.AccessGroup{{ID: "orders-writers", RoleBindings: []storage.AccessRoleBinding{{RoleID: "orders-producer", ClusterPatterns: []string{"^prod$"}, ResourcePatterns: []string{"^orders\\."}}}}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc:keycloak", PrincipalID: "alice", GroupID: "orders-writers"}},
	}
	mux := http.NewServeMux()
	server := New(Options{Access: store, Clusters: newFakeClusterStore(storage.Cluster{ID: "prod", Name: "Production"})})
	server.Register(mux)

	allowed := simulateAccessRequest(t, mux, accessSimulationRequest{PrincipalSource: "oidc:keycloak", PrincipalID: "alice", ClusterID: "prod", ResourceName: "orders.created", Capability: "message.produce"})
	if !allowed.Allowed || len(allowed.Traces) != 1 || allowed.Traces[0].RoleSetID != "orders-writers" || allowed.Traces[0].RoleID != "orders-producer" || !allowed.Traces[0].Matched {
		t.Fatalf("allowed simulation = %#v", allowed)
	}
	denied := simulateAccessRequest(t, mux, accessSimulationRequest{PrincipalSource: "oidc:keycloak", PrincipalID: "alice", ClusterID: "prod", ResourceName: "payments.created", Capability: "message.produce"})
	if denied.Allowed || denied.Code != "scope_denied" || len(denied.Traces) != 1 || denied.Traces[0].Code != "scope_denied" {
		t.Fatalf("denied simulation = %#v", denied)
	}
	direct, err := server.evaluatePrincipalAccess(t.Context(), accessPrincipal{Source: "oidc:keycloak", ID: "alice"}, access.EvaluationRequest{
		Capability: access.CapabilityMessageProduce,
		Target: access.Target{
			ClusterID: "prod",
			Resource:  "orders.created",
			Topic:     "orders.created",
		},
		ClusterPolicy: access.ClusterPolicy{CredentialsMode: access.CredentialsModeReadWrite},
	})
	if err != nil || direct.Allowed != allowed.Allowed || direct.Code != allowed.Code {
		t.Fatalf("direct decision=%#v err=%v simulation=%#v", direct, err, allowed)
	}
}

func simulateAccessRequest(t *testing.T, mux *http.ServeMux, request accessSimulationRequest) accessSimulationResponse {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	httpRequest := httptest.NewRequest(http.MethodPost, "/api/v1/access/simulate", bytes.NewReader(body))
	addCSRF(t, mux, httpRequest)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httpRequest)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var result accessSimulationResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}
