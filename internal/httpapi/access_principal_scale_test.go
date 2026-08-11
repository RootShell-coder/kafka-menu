package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestIdentityPrincipalDirectorySupportsFiveHundredUsersAndRoleProfileSearch(t *testing.T) {
	store := &fakeAccessStore{}
	for i := 0; i < 500; i++ {
		id := fmt.Sprintf("subject-%03d", i)
		store.principals = append(store.principals, storage.IdentityPrincipal{Source: "oidc", ID: id, Username: fmt.Sprintf("user-%03d", i)})
	}
	store.assignments = append(store.assignments, storage.UserGroupAssignment{PrincipalSource: "oidc", PrincipalID: "subject-347", GroupID: "payments-producer"})
	store.roles = append(store.roles, storage.AccessRole{ID: "produce-payments", Name: "Payments producer", Description: "Publish payment events"})
	store.groups = append(store.groups, storage.AccessGroup{ID: "payments-producer", Name: "Payment writers", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "produce-payments"}}})
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=25&filter=payments%20producer&sort=username&order=asc", nil))
	var page IdentityPrincipalListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || page.Total != 1 || len(page.Principals) != 1 || page.Principals[0].Username != "user-347" {
		t.Fatalf("unexpected filtered directory page: status=%d body=%#v", response.Code, page)
	}
}

func TestIdentityPrincipalDirectoryFiltersUsersWithoutRoles(t *testing.T) {
	store := &fakeAccessStore{principals: []storage.IdentityPrincipal{
		{Source: "oidc", ID: "assigned", Username: "alice"},
		{Source: "oidc", ID: "unassigned", Username: "bob"},
	}, assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc", PrincipalID: "assigned", GroupID: "reader"}}}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=25&filter=access%3Aunassigned&sort=username", nil))
	var page IdentityPrincipalListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || page.Total != 1 || page.Principals[0].Username != "bob" {
		t.Fatalf("unexpected unassigned page: status=%d body=%#v", response.Code, page)
	}
}

func TestIdentityPrincipalDirectoryStructuredFilters(t *testing.T) {
	now := time.Now().UTC()
	store := &fakeAccessStore{
		principals: []storage.IdentityPrincipal{
			{Source: "oidc:keycloak", ID: "alice", Username: "alice", LastSeenAt: now},
			{Source: "oidc:keycloak", ID: "bob", Username: "bob", LastSeenAt: now, SuspendedAt: now},
		},
		groups: []storage.AccessGroup{{ID: "payments", Name: "Payments operators", RoleBindings: []storage.AccessRoleBinding{{RoleID: "reader"}}}},
		roles:  []storage.AccessRole{{ID: "reader", Name: "Reader"}},
		assignments: []storage.UserGroupAssignment{
			{PrincipalSource: "oidc:keycloak", PrincipalID: "alice", GroupID: "payments"},
			{PrincipalSource: "oidc:keycloak", PrincipalID: "bob", GroupID: "payments"},
		},
		clusterAssignments: []storage.ClusterUserAssignment{{PrincipalSource: "oidc:keycloak", PrincipalID: "alice", ClusterID: "prod"}},
	}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=25&filter=status%3Aactive%20role_set%3Apayments%20cluster%3Aprod%20provider%3Akeycloak", nil))
	var page IdentityPrincipalListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || page.Total != 1 || len(page.Principals) != 1 || page.Principals[0].ID != "alice" {
		t.Fatalf("status=%d page=%#v", response.Code, page)
	}
}
