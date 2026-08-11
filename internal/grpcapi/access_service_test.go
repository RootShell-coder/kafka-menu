package grpcapi

import (
	"context"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestAccessServiceListsManyToManyUsers(t *testing.T) {
	store := &fakeGRPCAccessStore{principals: []storage.IdentityPrincipal{{Source: "oidc:issuer", ID: "alice", Username: "alice"}}, assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "reader"}, {PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "orders"}}}
	service := NewAccessService(AccessServiceOptions{Store: store, Authorizer: allowAccessManagement{}})
	response, err := service.ListUsers(context.Background(), ListAccessUsersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if response.Page.TotalSize != 1 || len(response.Users) != 1 || len(response.Users[0].GroupIDs) != 2 {
		t.Fatalf("users=%#v page=%#v", response.Users, response.Page)
	}
}

func TestAccessServiceReplacesGroupsWithTrustedAudit(t *testing.T) {
	store := &fakeGRPCAccessStore{}
	service := NewAccessService(AccessServiceOptions{Store: store, Mutations: store, Authorizer: allowAccessManagement{event: storage.AuditEvent{PrincipalSource: "local-root", PrincipalID: "root", DecisionCode: "allowed"}}})
	err := service.ReplaceUserGroups(context.Background(), ReplaceUserGroupsRequest{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupIDs: []string{"reader", "orders"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(store.replaced) != 2 || store.audit.Operation != "access.user.groups.replace" || store.audit.PrincipalID != "root" || store.audit.DecisionCode != "allowed" {
		t.Fatalf("groups=%#v audit=%#v", store.replaced, store.audit)
	}
}

func TestAccessServiceRejectsOIDCRoot(t *testing.T) {
	store := &fakeGRPCAccessStore{}
	service := NewAccessService(AccessServiceOptions{Store: store, Mutations: store, Authorizer: allowAccessManagement{}})
	if err := service.ReplaceUserGroups(context.Background(), ReplaceUserGroupsRequest{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupIDs: []string{"root"}}); err == nil {
		t.Fatal("expected OIDC root rejection")
	}
}

func TestAccessServicePreviewsScopedRolePermissions(t *testing.T) {
	store := &fakeGRPCAccessStore{roles: []storage.AccessRole{{ID: "producer", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}}}, groups: []storage.AccessGroup{{ID: "orders", Name: "Orders", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "producer", ClusterPatterns: []string{"^prod$"}, ResourcePatterns: []string{"^orders\\."}}}}}, assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "orders"}}}
	service := NewAccessService(AccessServiceOptions{Store: store, Authorizer: allowAccessManagement{}})
	response, err := service.PreviewEffectiveAccess(context.Background(), PreviewEffectiveAccessRequest{PrincipalSource: "oidc:issuer", PrincipalID: "alice", ClusterID: "prod", Topic: "orders.created"})
	if err != nil {
		t.Fatal(err)
	}
	var produce *EffectivePermission
	for i := range response.Permissions {
		if response.Permissions[i].Capability == "message.produce" {
			produce = &response.Permissions[i]
			break
		}
	}
	if len(response.GroupIDs) != 1 || produce == nil || !produce.Allowed || produce.Resource != "TOPIC_DATA" {
		t.Fatalf("preview=%#v produce=%#v", response, produce)
	}
}

func TestAccessServiceRoleSearchPaginationAndFieldMask(t *testing.T) {
	store := &fakeGRPCAccessStore{roles: []storage.AccessRole{
		{ID: "alpha", Name: "Alpha", Description: "topic reader", Permissions: []storage.AccessPermission{{Resource: "TOPIC", Action: "READ"}}},
		{ID: "beta", Name: "Beta", Description: "topic producer", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "PRODUCE"}}},
	}}
	service := NewAccessService(AccessServiceOptions{Store: store, Authorizer: allowAccessManagement{}})
	first, err := service.ListRoles(t.Context(), ListRolesRequest{Page: PageRequest{PageSize: 1, Filter: "topic", Sort: "name desc", FieldMask: []string{"name"}}})
	if err != nil {
		t.Fatal(err)
	}
	if first.Page.TotalSize != 2 || first.Page.NextPageToken == "" || len(first.Roles) != 1 || first.Roles[0].ID != "beta" || first.Roles[0].Name != "Beta" || first.Roles[0].Permissions != nil {
		t.Fatalf("first page = %#v", first)
	}
	second, err := service.ListRoles(t.Context(), ListRolesRequest{Page: PageRequest{PageSize: 1, Filter: "topic", Sort: "name desc", PageToken: first.Page.NextPageToken}})
	if err != nil || len(second.Roles) != 1 || second.Roles[0].ID != "alpha" || second.Page.NextPageToken != "" {
		t.Fatalf("second page = %#v err=%v", second, err)
	}
}

func TestAccessServiceGetsUserWithVerifiedEmailAndAssignments(t *testing.T) {
	store := &fakeGRPCAccessStore{
		principals:  []storage.IdentityPrincipal{{Source: "oidc:issuer", ID: "alice", Username: "alice", Email: "alice@example.test"}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "reader"}},
	}
	service := NewAccessService(AccessServiceOptions{Store: store, Authorizer: allowAccessManagement{}})
	user, err := service.GetUser(t.Context(), GetAccessUserRequest{PrincipalSource: "oidc:issuer", PrincipalID: "alice"})
	if err != nil || user.Email != "alice@example.test" || len(user.GroupIDs) != 1 || user.GroupIDs[0] != "reader" {
		t.Fatalf("user=%#v err=%v", user, err)
	}
}

func TestAccessServiceSimulateAndDiffUseTypedContracts(t *testing.T) {
	store := &fakeGRPCAccessStore{
		roles:       []storage.AccessRole{{ID: "producer", Permissions: []storage.AccessPermission{{Resource: "TOPIC_DATA", Action: "READ"}}}},
		groups:      []storage.AccessGroup{{ID: "orders", Name: "Orders", Kind: "custom", RoleBindings: []storage.AccessRoleBinding{{RoleID: "producer", ClusterPatterns: []string{"^prod$"}, ResourcePatterns: []string{"^orders\\."}}}}},
		assignments: []storage.UserGroupAssignment{{PrincipalSource: "oidc:issuer", PrincipalID: "alice", GroupID: "orders"}},
	}
	service := NewAccessService(AccessServiceOptions{Store: store, Authorizer: allowAccessManagement{}})
	simulation, err := service.SimulateAccess(t.Context(), SimulateAccessRequest{PrincipalSource: "oidc:issuer", PrincipalID: "alice", ClusterID: "prod", ResourceName: "orders.created", Capability: "message.read"})
	if err != nil || !simulation.Allowed || simulation.Resource != "TOPIC_DATA" {
		t.Fatalf("simulation=%#v err=%v", simulation, err)
	}
	diff, err := service.DiffRole(t.Context(), DiffAccessRoleRequest{Role: AccessRole{ID: "producer", Name: "Producer", Permissions: []AccessPermission{{Resource: "TOPIC_DATA", Action: "READ"}, {Resource: "TOPIC_DATA", Action: "PRODUCE"}}}})
	if err != nil || !diff.DangerousExpansion || len(diff.Added) != 1 || len(diff.AffectedPrincipals) != 1 {
		t.Fatalf("diff=%#v err=%v", diff, err)
	}
}

type allowAccessManagement struct{ event storage.AuditEvent }

func (a allowAccessManagement) AuthorizeAccessManagement(context.Context) (storage.AuditEvent, error) {
	return a.event, nil
}

type fakeGRPCAccessStore struct {
	roles       []storage.AccessRole
	groups      []storage.AccessGroup
	principals  []storage.IdentityPrincipal
	assignments []storage.UserGroupAssignment
	replaced    []string
	audit       storage.AuditEvent
}

func (f *fakeGRPCAccessStore) ListAccessRoles(context.Context) ([]storage.AccessRole, error) {
	return f.roles, nil
}
func (f *fakeGRPCAccessStore) ListAccessGroups(context.Context) ([]storage.AccessGroup, error) {
	return f.groups, nil
}
func (f *fakeGRPCAccessStore) GetAccessGroup(_ context.Context, id string) (storage.AccessGroup, error) {
	for _, group := range f.groups {
		if group.ID == id {
			return group, nil
		}
	}
	return storage.AccessGroup{}, storage.ErrNotFound
}
func (f *fakeGRPCAccessStore) GetAccessRole(_ context.Context, id string) (storage.AccessRole, error) {
	for _, role := range f.roles {
		if role.ID == id {
			return role, nil
		}
	}
	return storage.AccessRole{}, storage.ErrNotFound
}
func (f *fakeGRPCAccessStore) GetIdentityPrincipal(_ context.Context, source, id string) (storage.IdentityPrincipal, error) {
	for _, principal := range f.principals {
		if principal.Source == source && principal.ID == id {
			return principal, nil
		}
	}
	return storage.IdentityPrincipal{}, storage.ErrNotFound
}
func (f *fakeGRPCAccessStore) ListIdentityPrincipals(context.Context) ([]storage.IdentityPrincipal, error) {
	return f.principals, nil
}
func (f *fakeGRPCAccessStore) ListUserGroupAssignments(context.Context) ([]storage.UserGroupAssignment, error) {
	return f.assignments, nil
}
func (f *fakeGRPCAccessStore) ListUserGroupAssignmentsForPrincipal(_ context.Context, source, id string) ([]storage.UserGroupAssignment, error) {
	var result []storage.UserGroupAssignment
	for _, item := range f.assignments {
		if item.PrincipalSource == source && item.PrincipalID == id {
			result = append(result, item)
		}
	}
	return result, nil
}
func (f *fakeGRPCAccessStore) ReplaceUserGroupAssignmentsWithAudit(_ context.Context, _, _ string, groups []string, event storage.AuditEvent) error {
	f.replaced = append([]string(nil), groups...)
	f.audit = event
	return nil
}
func (f *fakeGRPCAccessStore) UpsertAccessRoleWithAudit(context.Context, storage.AccessRole, storage.AuditEvent) error {
	return nil
}
func (f *fakeGRPCAccessStore) DeleteAccessRoleWithAudit(context.Context, string, storage.AuditEvent) error {
	return nil
}
func (f *fakeGRPCAccessStore) UpsertAccessGroupWithAudit(context.Context, storage.AccessGroup, storage.AuditEvent) error {
	return nil
}
func (f *fakeGRPCAccessStore) DeleteAccessGroupWithAudit(context.Context, string, storage.AuditEvent) error {
	return nil
}
