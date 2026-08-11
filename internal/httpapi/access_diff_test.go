package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAccessRoleDiffReportsDangerousPermissionAndAffectedPrincipal(t *testing.T) {
	store := &fakeAccessStore{
		roles: []storage.AccessRole{{
			ID:          "orders",
			Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "READ"}},
		}},
		groups: []storage.AccessGroup{{
			ID:           "orders-users",
			RoleBindings: []storage.AccessRoleBinding{{RoleID: "orders"}},
		}},
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "oidc:keycloak",
			PrincipalID:     "alice",
			GroupID:         "orders-users",
		}},
	}
	request := accessDiffRequest{Role: &AccessRoleRequest{
		ID:   "orders",
		Name: "Orders",
		Permissions: []PermissionRow{
			{Resource: "TOPIC_DATA", Action: "READ"},
			{Resource: "TOPIC_DATA", Action: "PRODUCE"},
		},
	}}
	result := performAccessDiffRequest(t, store, "/api/v1/access/diff/role", request)

	if !result.DangerousExpansion || len(result.Added) != 1 || result.Added[0] != "TOPIC_DATA:PRODUCE" {
		t.Fatalf("diff = %#v", result)
	}
	if len(result.AffectedPrincipals) != 1 || result.AffectedPrincipals[0].ID != "alice" {
		t.Fatalf("affected principals = %#v", result.AffectedPrincipals)
	}
}

func TestAccessRoleSetDiffReportsWiderScope(t *testing.T) {
	store := &fakeAccessStore{
		groups: []storage.AccessGroup{{
			ID: "orders-users",
			RoleBindings: []storage.AccessRoleBinding{{
				RoleID:          "reader",
				ClusterPatterns: []string{"^prod$"},
			}},
		}},
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "oidc:keycloak",
			PrincipalID:     "alice",
			GroupID:         "orders-users",
		}},
	}
	request := accessDiffRequest{RoleSet: &AccessGroupRequest{
		ID:   "orders-users",
		Name: "Orders users",
		RoleBindings: []RoleBindingRow{{
			RoleID:          "reader",
			ClusterPatterns: []string{".*"},
		}},
	}}
	result := performAccessDiffRequest(t, store, "/api/v1/access/diff/role-set", request)

	if !result.DangerousExpansion || len(result.Added) != 1 || len(result.Removed) != 1 {
		t.Fatalf("diff = %#v", result)
	}
}

func performAccessDiffRequest(t *testing.T, store *fakeAccessStore, path string, request accessDiffRequest) accessDiffResponse {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	httpRequest := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	addCSRF(t, mux, httpRequest)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httpRequest)
	if response.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var result accessDiffResponse
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result
}
