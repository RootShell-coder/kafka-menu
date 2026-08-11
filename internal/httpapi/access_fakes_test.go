package httpapi

import (
	"context"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
	"time"
)

type fakeAccessStore struct {
	groups             []storage.AccessGroup
	roles              []storage.AccessRole
	roleVersions       []storage.AccessRoleVersion
	groupVersions      []storage.AccessGroupVersion
	assignments        []storage.UserGroupAssignment
	principals         []storage.IdentityPrincipal
	clusterAssignments []storage.ClusterUserAssignment
	err                error
	auditEvents        []storage.AuditEvent
	auditErr           error
}

func (f *fakeAccessStore) ListAccessRoleVersions(_ context.Context, id string) ([]storage.AccessRoleVersion, error) {
	result := []storage.AccessRoleVersion{}
	for _, version := range f.roleVersions {
		if version.RoleID == id {
			result = append(result, version)
		}
	}
	return result, f.err
}

func (f *fakeAccessStore) ListAccessGroupVersions(_ context.Context, id string) ([]storage.AccessGroupVersion, error) {
	result := []storage.AccessGroupVersion{}
	for _, version := range f.groupVersions {
		if version.GroupID == id {
			result = append(result, version)
		}
	}
	return result, f.err
}

func (f *fakeAccessStore) RestoreAccessRoleVersionWithAudit(_ context.Context, id string, version int, event storage.AuditEvent) error {
	for _, snapshot := range f.roleVersions {
		if snapshot.RoleID != id || snapshot.Version != version {
			continue
		}
		for index := range f.roles {
			if f.roles[index].ID == id {
				f.roles[index].Name = snapshot.Name
				f.roles[index].Description = snapshot.Description
				f.roles[index].Permissions = snapshot.Permissions
				f.roles[index].DefinitionVersion++
				f.auditEvents = append(f.auditEvents, event)
				return nil
			}
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) RestoreAccessGroupVersionWithAudit(_ context.Context, id string, version int, event storage.AuditEvent) error {
	for _, snapshot := range f.groupVersions {
		if snapshot.GroupID != id || snapshot.Version != version {
			continue
		}
		for index := range f.groups {
			if f.groups[index].ID == id {
				f.groups[index].Name = snapshot.Name
				f.groups[index].Description = snapshot.Description
				f.groups[index].RoleBindings = snapshot.RoleBindings
				f.groups[index].DefinitionVersion++
				f.auditEvents = append(f.auditEvents, event)
				return nil
			}
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) ListClusterUserAssignments(_ context.Context, clusterID string) ([]storage.ClusterUserAssignment, error) {
	if f.err != nil {
		return nil, f.err
	}
	result := make([]storage.ClusterUserAssignment, 0)
	for _, assignment := range f.clusterAssignments {
		if assignment.ClusterID == clusterID {
			result = append(result, assignment)
		}
	}
	return result, nil
}

func (f *fakeAccessStore) AssignClusterUserWithAudit(_ context.Context, assignment storage.ClusterUserAssignment, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	f.clusterAssignments = append(f.clusterAssignments, assignment)
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeAccessStore) DeleteClusterUserAssignmentWithAudit(_ context.Context, source, principalID, clusterID string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	for i, assignment := range f.clusterAssignments {
		if assignment.PrincipalSource == source && assignment.PrincipalID == principalID && assignment.ClusterID == clusterID {
			f.clusterAssignments = append(f.clusterAssignments[:i], f.clusterAssignments[i+1:]...)
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) UpsertIdentityPrincipal(_ context.Context, principal storage.IdentityPrincipal) error {
	if f.err != nil {
		return f.err
	}
	for i := range f.principals {
		if f.principals[i].Source == principal.Source && f.principals[i].ID == principal.ID {
			f.principals[i] = principal
			return nil
		}
	}
	f.principals = append(f.principals, principal)
	return nil
}

func (f *fakeAccessStore) ListIdentityPrincipals(context.Context) ([]storage.IdentityPrincipal, error) {
	if f.err != nil {
		return nil, f.err
	}
	return append([]storage.IdentityPrincipal(nil), f.principals...), nil
}

func (f *fakeAccessStore) GetIdentityPrincipal(_ context.Context, source, id string) (storage.IdentityPrincipal, error) {
	for _, principal := range f.principals {
		if principal.Source == source && principal.ID == id {
			return principal, nil
		}
	}
	return storage.IdentityPrincipal{}, storage.ErrNotFound
}

func (f *fakeAccessStore) SetIdentityPrincipalSuspendedWithAudit(_ context.Context, source, id string, suspended bool, event storage.AuditEvent) error {
	for index := range f.principals {
		if f.principals[index].Source == source && f.principals[index].ID == id {
			if suspended {
				f.principals[index].SuspendedAt = time.Now().UTC()
			} else {
				f.principals[index].SuspendedAt = time.Time{}
			}
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) DeleteIdentityPrincipalWithAudit(_ context.Context, source, id string, event storage.AuditEvent) error {
	for index, principal := range f.principals {
		if principal.Source == source && principal.ID == id {
			f.principals = append(f.principals[:index], f.principals[index+1:]...)
			kept := f.assignments[:0]
			for _, assignment := range f.assignments {
				if assignment.PrincipalSource != source || assignment.PrincipalID != id {
					kept = append(kept, assignment)
				}
			}
			f.assignments = kept
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) ListAccessGroups(context.Context) ([]storage.AccessGroup, error) {
	if f.err != nil {
		return nil, f.err
	}
	return append([]storage.AccessGroup(nil), f.groups...), nil
}

func (f *fakeAccessStore) GetAccessGroup(_ context.Context, id string) (storage.AccessGroup, error) {
	if f.err != nil {
		return storage.AccessGroup{}, f.err
	}
	for _, group := range f.groups {
		if group.ID == id {
			return group, nil
		}
	}
	return storage.AccessGroup{}, storage.ErrNotFound
}

func (f *fakeAccessStore) UpsertAccessGroup(_ context.Context, group storage.AccessGroup) error {
	if f.err != nil {
		return f.err
	}
	for i := range f.groups {
		if f.groups[i].ID == group.ID {
			f.groups[i] = group
			return nil
		}
	}
	f.groups = append(f.groups, group)
	return nil
}

func (f *fakeAccessStore) DeleteAccessGroup(_ context.Context, id string) error {
	if f.err != nil {
		return f.err
	}
	for i := range f.groups {
		if f.groups[i].ID == id {
			f.groups = append(f.groups[:i], f.groups[i+1:]...)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) ListUserGroupAssignments(context.Context) ([]storage.UserGroupAssignment, error) {
	if f.err != nil {
		return nil, f.err
	}
	return append([]storage.UserGroupAssignment(nil), f.assignments...), nil
}

func (f *fakeAccessStore) ListUserGroupAssignmentsForPrincipal(_ context.Context, source, principalID string) ([]storage.UserGroupAssignment, error) {
	if f.err != nil {
		return nil, f.err
	}
	var result []storage.UserGroupAssignment
	for _, assignment := range f.assignments {
		if assignment.PrincipalSource == source && assignment.PrincipalID == principalID {
			result = append(result, assignment)
		}
	}
	return result, nil
}

func (f *fakeAccessStore) ListAccessRoles(context.Context) ([]storage.AccessRole, error) {
	return append([]storage.AccessRole(nil), f.roles...), f.err
}
func (f *fakeAccessStore) GetAccessRole(_ context.Context, id string) (storage.AccessRole, error) {
	for _, role := range f.roles {
		if role.ID == id {
			return role, nil
		}
	}
	return storage.AccessRole{}, storage.ErrNotFound
}
func (f *fakeAccessStore) UpsertAccessRoleWithAudit(_ context.Context, role storage.AccessRole, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	for i := range f.roles {
		if f.roles[i].ID == role.ID {
			f.roles[i] = role
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	f.roles = append(f.roles, role)
	f.auditEvents = append(f.auditEvents, event)
	return nil
}
func (f *fakeAccessStore) DeleteAccessRoleWithAudit(_ context.Context, id string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	for i := range f.roles {
		if f.roles[i].ID == id {
			f.roles = append(f.roles[:i], f.roles[i+1:]...)
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) GetAccessRoleUsage(_ context.Context, id string) (storage.AccessRoleUsage, error) {
	usage := storage.AccessRoleUsage{}
	for _, group := range f.groups {
		for _, binding := range group.RoleBindings {
			if binding.RoleID == id {
				usage.RoleSetIDs = append(usage.RoleSetIDs, group.ID)
				break
			}
		}
	}
	return usage, f.err
}

func (f *fakeAccessStore) ArchiveAccessRoleWithAudit(_ context.Context, id string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	for i := range f.roles {
		if f.roles[i].ID == id && f.roles[i].Kind == "custom" && f.roles[i].ArchivedAt == "" {
			f.roles[i].ArchivedAt = "2026-07-16T00:00:00Z"
			f.auditEvents = append(f.auditEvents, event)
			return nil
		}
	}
	return storage.ErrNotFound
}

func (f *fakeAccessStore) UpsertAccessGroupWithAudit(ctx context.Context, group storage.AccessGroup, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.UpsertAccessGroup(ctx, group); err != nil {
		return err
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeAccessStore) DeleteAccessGroupWithAudit(ctx context.Context, id string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	if err := f.DeleteAccessGroup(ctx, id); err != nil {
		return err
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func (f *fakeAccessStore) ReplaceUserGroupAssignmentsWithAudit(_ context.Context, source, principalID string, groupIDs []string, event storage.AuditEvent) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	kept := f.assignments[:0]
	for _, assignment := range f.assignments {
		if assignment.PrincipalSource != source || assignment.PrincipalID != principalID {
			kept = append(kept, assignment)
		}
	}
	f.assignments = kept
	for _, groupID := range groupIDs {
		f.assignments = append(f.assignments, storage.UserGroupAssignment{PrincipalSource: source, PrincipalID: principalID, GroupID: groupID})
	}
	f.auditEvents = append(f.auditEvents, event)
	return nil
}

func hasCapabilityRow(rows []CapabilityRow, name string) bool {
	return findCapabilityRow(rows, name) != nil
}

func findCapabilityRow(rows []CapabilityRow, name string) *CapabilityRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}

func findGroupRow(rows []GroupRow, id string) *GroupRow {
	for i := range rows {
		if rows[i].ID == id {
			return &rows[i]
		}
	}
	return nil
}

func hasGrant(rows []CapabilityGrantRow, capability string) bool {
	for _, row := range rows {
		if row.Capability == capability {
			return true
		}
	}
	return false
}

func findEffectiveCapability(rows []EffectiveCapabilityRow, name string) *EffectiveCapabilityRow {
	for i := range rows {
		if rows[i].Name == name {
			return &rows[i]
		}
	}
	return nil
}
