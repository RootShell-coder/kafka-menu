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

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAccessCapabilitiesEndpointReturnsCatalog(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/capabilities", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body CapabilityCatalogResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Total == 0 || !hasCapabilityRow(body.Capabilities, "user_admin.update") || !hasCapabilityRow(body.Capabilities, "message.read") {
		t.Fatalf("unexpected capability catalog: %#v", body)
	}
	for _, capability := range body.Capabilities {
		if capability.Resource == "" || capability.Action == "" || capability.Category == "" || capability.ResourceLabel == "" || capability.ActionLabel == "" {
			t.Fatalf("capability is missing permission catalog metadata: %#v", capability)
		}
	}
}

func TestAccessGroupsEndpointReturnsBuiltinGroups(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/groups", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body GroupsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	root := findGroupRow(body.Groups, "root")
	if root == nil || !root.ReadOnly || !root.LocalOnly {
		t.Fatalf("root group is not immutable local-only: %#v", root)
	}
	admin := findGroupRow(body.Groups, "admin")
	if admin == nil || admin.LocalOnly || !hasGrant(admin.Capabilities, "user_admin.update") {
		t.Fatalf("unexpected admin group: %#v", admin)
	}
}

func TestAccessGroupsEndpointIncludesCustomGroups(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		roles: []storage.AccessRole{{ID: "topic-reader", Name: "Topic reader", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}}},
		groups: []storage.AccessGroup{{
			ID:           "custom-ops",
			Name:         "Ops",
			Description:  "Scoped operators",
			Kind:         "custom",
			RoleBindings: []storage.AccessRoleBinding{{RoleID: "topic-reader", ResourcePatterns: []string{"^orders-.*$"}}},
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/groups", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body GroupsResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	custom := findGroupRow(body.Groups, "custom-ops")
	if custom == nil || custom.Kind != "custom" || !hasGrant(custom.Capabilities, "topic.view") {
		t.Fatalf("custom group was not returned: %#v", body.Groups)
	}
}

func TestAccessGroupEndpointReturnsCustomGroup(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		roles: []storage.AccessRole{{ID: "settings-reader", Name: "Settings reader", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "SETTINGS", Action: "READ"}}}},
		groups: []storage.AccessGroup{{
			ID:           "custom-ops",
			Name:         "Ops",
			Kind:         "custom",
			RoleBindings: []storage.AccessRoleBinding{{RoleID: "settings-reader"}},
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/groups/custom-ops", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body GroupResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Group.ID != "custom-ops" || !hasGrant(body.Group.Capabilities, "settings.view") {
		t.Fatalf("unexpected custom group: %#v", body.Group)
	}
}

func TestAccessGroupEndpointReturnsNotFound(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/groups/missing", nil))

	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusNotFound)
	}
}

func TestAccessRolesEndpointCreatesAndListsCustomRole(t *testing.T) {
	store := &fakeAccessStore{}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/roles", bytes.NewReader([]byte(`{"id":"producer","name":"Producer","permissions":[{"resource":"TOPIC_DATA","action":"PRODUCE"}]}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("create role status=%d: %s", response.Code, response.Body.String())
	}
	if len(store.roles) != 1 || len(store.auditEvents) != 1 || store.auditEvents[0].Operation != "access.role.upsert" {
		t.Fatalf("roles=%#v audit=%#v", store.roles, store.auditEvents)
	}
	listed := httptest.NewRecorder()
	mux.ServeHTTP(listed, httptest.NewRequest(http.MethodGet, "/api/v1/access/roles", nil))
	var body RolesResponse
	if err := json.Unmarshal(listed.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Total != 1 || body.Roles[0].Permissions[0].Action != "PRODUCE" {
		t.Fatalf("roles response=%#v", body)
	}
}

func TestAccessRolesEndpointRejectsUnsupportedPermission(t *testing.T) {
	store := &fakeAccessStore{}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/roles", bytes.NewReader([]byte(`{"id":"legacy","name":"Legacy","permissions":[{"resource":"GROUP","action":"MANAGE"}]}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status=%d, want %d: %s", response.Code, http.StatusBadRequest, response.Body.String())
	}
	if len(store.roles) != 0 || len(store.auditEvents) != 0 {
		t.Fatalf("unsupported permission mutated storage: roles=%#v audit=%#v", store.roles, store.auditEvents)
	}
}

func TestAccessRoleCloneCopiesPermissionsIntoIndependentCustomRole(t *testing.T) {
	store := &fakeAccessStore{roles: []storage.AccessRole{{ID: "reader", Name: "reader", Kind: "builtin", ReadOnly: true, DefinitionVersion: 3, Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}}}}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/roles/reader/clone", bytes.NewReader([]byte(`{"id":"topic-reader","name":"Topic reader","description":"Clone"}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("status=%d: %s", response.Code, response.Body.String())
	}
	if len(store.roles) != 2 || store.roles[1].Kind != "custom" || len(store.roles[1].Permissions) != 1 || store.roles[1].Permissions[0].Resource != "TOPIC" {
		t.Fatalf("cloned roles = %#v", store.roles)
	}
	store.roles[1].Permissions[0].Action = "DELETE"
	if store.roles[0].Permissions[0].Action != "READ" {
		t.Fatal("clone shares permission storage with source")
	}
}

func TestAccessRoleUsagePreviewAndArchivePreserveBindings(t *testing.T) {
	store := &fakeAccessStore{
		roles:  []storage.AccessRole{{ID: "producer", Name: "Producer", Kind: "custom"}},
		groups: []storage.AccessGroup{{ID: "orders", RoleBindings: []storage.AccessRoleBinding{{RoleID: "producer"}}}},
	}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)
	usage := httptest.NewRecorder()
	mux.ServeHTTP(usage, httptest.NewRequest(http.MethodGet, "/api/v1/access/roles/producer/usage", nil))
	if usage.Code != http.StatusOK || !strings.Contains(usage.Body.String(), `"role_set_ids":["orders"]`) {
		t.Fatalf("usage status=%d: %s", usage.Code, usage.Body.String())
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/roles/producer/archive", bytes.NewReader([]byte(`{"confirmation":"ARCHIVE ROLE producer"}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent || store.roles[0].ArchivedAt == "" || store.groups[0].RoleBindings[0].RoleID != "producer" {
		t.Fatalf("archive status=%d roles=%#v groups=%#v body=%s", response.Code, store.roles, store.groups, response.Body.String())
	}
}

func TestEffectiveAccessExpandsScopedRoleBindings(t *testing.T) {
	store := &fakeAccessStore{
		roles:       []storage.AccessRole{{ID: "producer", Name: "Producer", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}}},
		groups:      []storage.AccessGroup{{ID: "orders", Name: "Orders", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "producer", ClusterPatterns: []string{"^local$"}, ResourcePatterns: []string{"^orders\\."}}}}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "local", PrincipalID: "local-admin", GroupID: "orders"}},
	}
	server := New(Options{Access: store})
	group, err := server.effectiveGroup(context.Background(), accessPrincipal{Source: "local", ID: "local-admin"})
	if err != nil {
		t.Fatal(err)
	}
	effective := access.NewEffectiveAccess(group)
	allowed := effective.Evaluate(access.EvaluationRequest{Capability: access.CapabilityMessageProduce, Target: access.Target{ClusterID: "local", Topic: "orders.created"}})
	denied := effective.Evaluate(access.EvaluationRequest{Capability: access.CapabilityMessageProduce, Target: access.Target{ClusterID: "local", Topic: "payments.created"}})
	if !allowed.Allowed || denied.Allowed {
		t.Fatalf("allowed=%#v denied=%#v", allowed, denied)
	}
}

func TestEffectiveAccessUnionsAssignedRoleSets(t *testing.T) {
	store := &fakeAccessStore{
		roles: []storage.AccessRole{
			{ID: "reader", Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}},
			{ID: "producer", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}},
		},
		groups: []storage.AccessGroup{
			{ID: "read-orders", RoleBindings: []storage.AccessRoleBinding{{RoleID: "reader", ResourcePatterns: []string{"^orders$"}}}},
			{ID: "write-orders", RoleBindings: []storage.AccessRoleBinding{{RoleID: "producer", ResourcePatterns: []string{"^orders$"}}}},
		},
		assignments: []storage.UserGroupAssignment{
			{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "write-orders"},
			{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "read-orders"},
		},
	}
	server := New(Options{Access: store})
	group, err := server.effectiveGroup(context.Background(), accessPrincipal{Source: "oidc:issuer", ID: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	effective := access.NewEffectiveAccess(group)
	target := access.Target{Topic: "orders"}
	if !effective.Evaluate(access.EvaluationRequest{Capability: access.CapabilityTopicView, Target: target}).Allowed {
		t.Fatal("topic.view must be allowed by the first Role Set")
	}
	if !effective.Evaluate(access.EvaluationRequest{Capability: access.CapabilityMessageProduce, Target: target}).Allowed {
		t.Fatal("message.produce must be allowed by the second Role Set")
	}
	if effective.Evaluate(access.EvaluationRequest{Capability: access.CapabilityMessageProduce, Target: access.Target{Topic: "payments"}}).Allowed {
		t.Fatal("union must not widen a binding resource scope")
	}
}

func TestEffectiveAccessDefaultsUnassignedOIDCPrincipalToDeny(t *testing.T) {
	server := New(Options{Access: &fakeAccessStore{}})
	group, err := server.effectiveGroup(context.Background(), accessPrincipal{Source: "oidc:issuer", ID: "unassigned"})
	if err != nil {
		t.Fatal(err)
	}
	decision := access.NewEffectiveAccess(group).Evaluate(access.EvaluationRequest{Capability: access.CapabilityClusterView})
	if decision.Allowed || group.Name != "No roles assigned" {
		t.Fatalf("group=%#v decision=%#v", group, decision)
	}
}

func TestEffectiveAccessEndpointUsesStoredAssignment(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "local",
			PrincipalID:     "local-admin",
			GroupID:         "guest",
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Group.ID != "effective:local:local-admin" {
		t.Fatalf("group id = %q, want effective principal group", body.Group.ID)
	}
	messageRead := findEffectiveCapability(body.Capabilities, "message.read")
	if messageRead == nil || messageRead.Granted || messageRead.Allowed {
		t.Fatalf("guest must not receive message.read, got %#v", messageRead)
	}
}

func TestEffectiveAccessEndpointUsesStoredCustomAssignment(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		roles: []storage.AccessRole{{ID: "topic-reader", Name: "Topic reader", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}}},
		groups: []storage.AccessGroup{{
			ID:           "custom-viewers",
			Name:         "Viewers",
			Kind:         "custom",
			RoleBindings: []storage.AccessRoleBinding{{RoleID: "topic-reader"}},
		}},
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "local",
			PrincipalID:     "local-admin",
			GroupID:         "custom-viewers",
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Group.ID != "effective:local:local-admin" {
		t.Fatalf("group id = %q, want effective principal group", body.Group.ID)
	}
	topicView := findEffectiveCapability(body.Capabilities, "topic.view")
	if topicView == nil || !topicView.Granted || !topicView.Allowed {
		t.Fatalf("custom topic.view should be allowed, got %#v", topicView)
	}
	userAdmin := findEffectiveCapability(body.Capabilities, "user_admin.update")
	if userAdmin == nil || userAdmin.Granted || userAdmin.Allowed {
		t.Fatalf("custom group must not receive user_admin.update, got %#v", userAdmin)
	}
}

func TestEffectiveAccessEndpointCanPreviewAssignedPrincipal(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "oidc",
			PrincipalID:     "user-1",
			GroupID:         "guest",
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/effective?source=oidc&principal_id=user-1", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Principal.Source != "oidc" || body.Principal.ID != "user-1" || body.Group.ID != "effective:oidc:user-1" {
		t.Fatalf("unexpected preview: %#v", body)
	}
}

func TestEffectiveAccessEndpointCanPreviewUnassignedPrincipal(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{}}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/access/effective?source=oidc%3Atest-provider&principal_id=unassigned-user", nil)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Group.ID != "effective:oidc:test-provider:unassigned-user" || len(body.Group.Capabilities) != 0 {
		t.Fatalf("unexpected unassigned access preview: %#v", body.Group)
	}
}

func TestEffectiveAccessEndpointRequiresGroupManageForOtherPrincipalPreview(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "local",
			PrincipalID:     "local-admin",
			GroupID:         "guest",
		}},
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/effective?source=oidc&principal_id=user-1", nil))

	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusForbidden)
	}
}

func TestEffectiveAccessEndpointAppliesReadonlyClusterPolicy(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Cluster: kafka.ClusterConfig{
		ID:               "prod",
		Name:             "Production",
		BootstrapServers: []string{"kafka:9092"},
		ReadOnly:         true,
	}}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/effective", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusOK)
	}
	var body EffectiveAccessResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Principal.ID != "local-admin" || body.Group.ID != "admin" {
		t.Fatalf("unexpected principal/group: %#v", body)
	}
	topicDelete := findEffectiveCapability(body.Capabilities, "topic.delete")
	if topicDelete == nil || !topicDelete.Granted || topicDelete.Allowed || topicDelete.Code != "cluster_readonly" {
		t.Fatalf("topic.delete should be granted but denied by cluster policy: %#v", topicDelete)
	}
	settingsView := findEffectiveCapability(body.Capabilities, "settings.view")
	if settingsView == nil || !settingsView.Allowed {
		t.Fatalf("settings.view should stay allowed: %#v", settingsView)
	}
}

func TestUpsertAccessGroupEndpointRequiresGroupManage(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{
		assignments: []storage.UserGroupAssignment{{
			PrincipalSource: "local",
			PrincipalID:     "local-admin",
			GroupID:         "guest",
		}},
	}
	New(Options{Access: accessStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups", bytes.NewReader([]byte(`{
		"id":"custom-ops",
		"name":"Ops",
		"capabilities":[{"capability":"topic.view"}]
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusForbidden)
	}
	if len(accessStore.groups) != 0 {
		t.Fatalf("group should not be saved: %#v", accessStore.groups)
	}
}

func TestUpsertAccessGroupEndpointStoresCustomGroupAndAudits(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{roles: []storage.AccessRole{{ID: "topic-reader", Name: "Topic reader", Kind: "custom", Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}}}}
	auditStore := &fakeAuditStore{}
	New(Options{Access: accessStore, Audit: auditStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups", bytes.NewReader([]byte(`{
		"id":"custom-ops",
		"name":"Ops",
		"description":"Scoped ops",
		"role_bindings":[{"role_id":"topic-reader","resource_patterns":["^orders-.*$"]}]
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	var body GroupResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Group.ID != "custom-ops" || len(body.Group.RoleBindings) != 1 || body.Group.RoleBindings[0].RoleID != "topic-reader" {
		t.Fatalf("unexpected group response: %#v", body.Group)
	}
	if len(accessStore.auditEvents) != 1 || accessStore.auditEvents[0].Operation != "access.group.upsert" || !accessStore.auditEvents[0].Success {
		t.Fatalf("unexpected audit events: %#v", accessStore.auditEvents)
	}
}

func TestUpsertAccessGroupEndpointRejectsLegacyCapabilitiesField(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{}
	New(Options{Access: accessStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups", bytes.NewReader([]byte(`{
		"id":"custom-ops",
		"name":"Ops",
		"capabilities":[{"capability":"topic.view"}]
	}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestDeleteAccessGroupEndpointRejectsBuiltinGroup(t *testing.T) {
	mux := http.NewServeMux()
	New(Options{Access: &fakeAccessStore{}}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodDelete, "/api/v1/access/groups/admin", nil)
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestReplaceUserGroupsEndpointStoresMultipleAssignments(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{}
	New(Options{Access: accessStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/access/users/oidc/user-1/groups", bytes.NewReader([]byte(`{"group_ids":["guest","user"]}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusNoContent, response.Body.String())
	}
	if len(accessStore.assignments) != 2 || accessStore.assignments[0].GroupID != "guest" || accessStore.assignments[1].GroupID != "user" {
		t.Fatalf("unexpected assignments: %#v", accessStore.assignments)
	}
}

func TestAssignOwnGroupAuditsOriginalAuthorizationDecision(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{}
	New(Options{Access: accessStore}).Register(mux)

	request := httptest.NewRequest(http.MethodPut, "/api/v1/access/users/local/local-admin/groups", bytes.NewReader([]byte(`{"group_ids":["guest"]}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204: %s", response.Code, response.Body.String())
	}
	if len(accessStore.auditEvents) != 1 {
		t.Fatalf("audit events = %#v", accessStore.auditEvents)
	}
	event := accessStore.auditEvents[0]
	if event.EffectiveGroupID != "admin" || event.DecisionCode != "allowed" || event.Capability != "user_admin.update" {
		t.Fatalf("audit did not preserve pre-mutation decision: %#v", event)
	}
}

func TestAccessMutationDoesNotRunWhenTransactionalAuditFails(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{auditErr: errors.New("audit unavailable")}
	New(Options{Access: accessStore, Audit: &fakeAuditStore{err: errors.New("audit unavailable")}}).Register(mux)

	request := httptest.NewRequest(http.MethodPost, "/api/v1/access/groups", bytes.NewReader([]byte(`{"id":"custom-ops","name":"Ops","role_bindings":[]}`)))
	addCSRF(t, mux, request)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500: %s", response.Code, response.Body.String())
	}
	if len(accessStore.groups) != 0 {
		t.Fatalf("group changed despite audit failure: %#v", accessStore.groups)
	}
}

func TestReplaceUserGroupsEndpointRejectsOIDCRootAssignment(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{}
	New(Options{Access: accessStore}).Register(mux)

	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/api/v1/access/users/"+testOIDCSource+"/user-1/groups", bytes.NewReader([]byte(`{"group_ids":["root"]}`)))
	addCSRF(t, mux, request)
	mux.ServeHTTP(response, request)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusBadRequest, response.Body.String())
	}
	if len(accessStore.assignments) != 0 {
		t.Fatalf("OIDC root assignment was stored: %#v", accessStore.assignments)
	}
}

func TestListIdentityPrincipalsEndpointRequiresGroupManage(t *testing.T) {
	mux := http.NewServeMux()
	accessStore := &fakeAccessStore{principals: []storage.IdentityPrincipal{{Source: "oidc", ID: "subject-1", Username: "alice"}}, assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc", PrincipalID: "subject-1", GroupID: "reader"}}}
	New(Options{Access: accessStore}).Register(mux)

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d: %s", response.Code, http.StatusOK, response.Body.String())
	}
	var body IdentityPrincipalListResponse
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode identity principals: %v", err)
	}
	if body.Total != 1 || body.Principals[0].Username != "alice" || len(body.Principals[0].GroupIDs) != 1 || body.Principals[0].GroupIDs[0] != "reader" {
		t.Fatalf("unexpected identity principals: %#v", body)
	}

	accessStore.assignments = []storage.UserGroupAssignment{{PrincipalSource: "local", PrincipalID: "local-admin", GroupID: "guest"}}
	denied := httptest.NewRecorder()
	mux.ServeHTTP(denied, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals", nil))
	if denied.Code != http.StatusForbidden {
		t.Fatalf("guest status = %d, want %d", denied.Code, http.StatusForbidden)
	}
}

func TestListIdentityPrincipalsFiltersSortsAndPages(t *testing.T) {
	store := &fakeAccessStore{
		principals: []storage.IdentityPrincipal{
			{Source: "oidc", ID: "3", Username: "charlie"},
			{Source: "oidc", ID: "1", Username: "alice"},
			{Source: "oidc", ID: "2", Username: "bob"},
		},
		assignments: []storage.UserGroupAssignment{
			{PrincipalSource: "oidc", PrincipalID: "1", GroupID: "reader"},
			{PrincipalSource: "oidc", PrincipalID: "2", GroupID: "operator"},
		},
	}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	first := httptest.NewRecorder()
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=1&sort=username&order=asc", nil))
	var page IdentityPrincipalListResponse
	if err := json.Unmarshal(first.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if first.Code != http.StatusOK || page.Total != 3 || len(page.Principals) != 1 || page.Principals[0].Username != "alice" || page.NextPageToken == "" {
		t.Fatalf("unexpected first page: status=%d body=%#v", first.Code, page)
	}
	nextToken := page.NextPageToken
	store.principals = append(store.principals, storage.IdentityPrincipal{Source: "oidc", ID: "0", Username: "aaron"})
	second := httptest.NewRecorder()
	mux.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=1&sort=username&order=asc&page_token="+nextToken, nil))
	if err := json.Unmarshal(second.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if second.Code != http.StatusOK || len(page.Principals) != 1 || page.Principals[0].Username != "bob" {
		t.Fatalf("keyset cursor repeated or skipped a row after insertion: status=%d body=%#v", second.Code, page)
	}

	filtered := httptest.NewRecorder()
	mux.ServeHTTP(filtered, httptest.NewRequest(http.MethodGet, "/api/v1/access/principals?page_size=25&filter=operator&sort=username", nil))
	if err := json.Unmarshal(filtered.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if page.Total != 1 || len(page.Principals) != 1 || page.Principals[0].Username != "bob" {
		t.Fatalf("unexpected filtered page: %#v", page)
	}
}

func TestIdentityPrincipalSuspendActivateAndDeleteLifecycle(t *testing.T) {
	principal := storage.IdentityPrincipal{Source: "oidc:keycloak", ID: "subject-2", Username: "alice", Email: "alice@example.test"}
	store := &fakeAccessStore{principals: []storage.IdentityPrincipal{principal}}
	mux := http.NewServeMux()
	New(Options{Access: store}).Register(mux)

	suspend := httptest.NewRecorder()
	suspendRequest := httptest.NewRequest(http.MethodPost, "/api/v1/access/principals/oidc:keycloak/subject-2/suspend", nil)
	addCSRF(t, mux, suspendRequest)
	mux.ServeHTTP(suspend, suspendRequest)
	if suspend.Code != http.StatusNoContent || store.principals[0].SuspendedAt.IsZero() {
		t.Fatalf("suspend status=%d principal=%#v body=%s", suspend.Code, store.principals[0], suspend.Body.String())
	}
	activate := httptest.NewRecorder()
	activateRequest := httptest.NewRequest(http.MethodPost, "/api/v1/access/principals/oidc:keycloak/subject-2/activate", nil)
	addCSRF(t, mux, activateRequest)
	mux.ServeHTTP(activate, activateRequest)
	if activate.Code != http.StatusNoContent || !store.principals[0].SuspendedAt.IsZero() {
		t.Fatalf("activate status=%d principal=%#v body=%s", activate.Code, store.principals[0], activate.Body.String())
	}

	wrong := httptest.NewRecorder()
	wrongRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/access/principals/oidc:keycloak/subject-2", strings.NewReader(`{"confirmation":"wrong@example.test"}`))
	addCSRF(t, mux, wrongRequest)
	mux.ServeHTTP(wrong, wrongRequest)
	if wrong.Code != http.StatusBadRequest || len(store.principals) != 1 {
		t.Fatalf("wrong confirmation status=%d principals=%#v", wrong.Code, store.principals)
	}
	deleted := httptest.NewRecorder()
	deletedRequest := httptest.NewRequest(http.MethodDelete, "/api/v1/access/principals/oidc:keycloak/subject-2", strings.NewReader(`{"confirmation":"alice@example.test"}`))
	addCSRF(t, mux, deletedRequest)
	mux.ServeHTTP(deleted, deletedRequest)
	if deleted.Code != http.StatusNoContent || len(store.principals) != 0 {
		t.Fatalf("delete status=%d principals=%#v body=%s", deleted.Code, store.principals, deleted.Body.String())
	}
}
