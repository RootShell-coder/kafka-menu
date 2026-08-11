package grpcapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type AccessService struct {
	store      AccessStore
	mutations  AccessMutationStore
	authorizer AccessManagementAuthorizer
	timeout    time.Duration
}
type AccessServiceOptions struct {
	Store      AccessStore
	Mutations  AccessMutationStore
	Authorizer AccessManagementAuthorizer
	Timeout    time.Duration
}

func NewAccessService(options AccessServiceOptions) AccessService {
	mutations := options.Mutations
	if mutations == nil {
		mutations, _ = options.Store.(AccessMutationStore)
	}
	return AccessService{store: options.Store, mutations: mutations, authorizer: options.Authorizer, timeout: defaultTimeout(options.Timeout)}
}

func (s AccessService) UpsertRole(ctx context.Context, request UpsertRoleRequest) (AccessRole, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	event, err := s.authorize(ctx)
	if err != nil {
		return AccessRole{}, err
	}
	if s.mutations == nil {
		return AccessRole{}, fmt.Errorf("access mutation storage is unavailable")
	}
	role := storageRoleFromGRPC(request.Role)
	prepareAccessAudit(&event, "access.role.upsert", "role", role.ID, request)
	if err := s.mutations.UpsertAccessRoleWithAudit(ctx, role, event); err != nil {
		return AccessRole{}, fmt.Errorf("upsert access role: %w", err)
	}
	stored, err := s.store.GetAccessRole(ctx, role.ID)
	if err != nil {
		return AccessRole{}, fmt.Errorf("load saved access role: %w", err)
	}
	return accessRoleFromStorage(stored), nil
}

func (s AccessService) DeleteRole(ctx context.Context, request DeleteRoleRequest) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	event, err := s.authorize(ctx)
	if err != nil {
		return err
	}
	if s.mutations == nil {
		return fmt.Errorf("access mutation storage is unavailable")
	}
	prepareAccessAudit(&event, "access.role.delete", "role", request.ID, nil)
	return s.mutations.DeleteAccessRoleWithAudit(ctx, strings.TrimSpace(request.ID), event)
}

func (s AccessService) UpsertGroup(ctx context.Context, request UpsertAccessGroupRequest) (AccessGroup, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	event, err := s.authorize(ctx)
	if err != nil {
		return AccessGroup{}, err
	}
	if s.mutations == nil {
		return AccessGroup{}, fmt.Errorf("access mutation storage is unavailable")
	}
	group := storageGroupFromGRPC(request.Group)
	group.OwnerSource = event.PrincipalSource
	group.OwnerID = event.PrincipalID
	prepareAccessAudit(&event, "access.group.upsert", "group", group.ID, request)
	if err := s.mutations.UpsertAccessGroupWithAudit(ctx, group, event); err != nil {
		return AccessGroup{}, fmt.Errorf("upsert access group: %w", err)
	}
	stored, err := s.store.GetAccessGroup(ctx, group.ID)
	if err != nil {
		return AccessGroup{}, fmt.Errorf("load saved access group: %w", err)
	}
	return accessGroupFromStorage(stored), nil
}

func (s AccessService) DeleteGroup(ctx context.Context, request DeleteAccessGroupRequest) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	event, err := s.authorize(ctx)
	if err != nil {
		return err
	}
	if s.mutations == nil {
		return fmt.Errorf("access mutation storage is unavailable")
	}
	prepareAccessAudit(&event, "access.group.delete", "group", request.ID, nil)
	return s.mutations.DeleteAccessGroupWithAudit(ctx, strings.TrimSpace(request.ID), event)
}

func (s AccessService) ReplaceUserGroups(ctx context.Context, request ReplaceUserGroupsRequest) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	event, err := s.authorize(ctx)
	if err != nil {
		return err
	}
	if s.mutations == nil {
		return fmt.Errorf("access mutation storage is unavailable")
	}
	source, id := strings.TrimSpace(request.PrincipalSource), strings.TrimSpace(request.PrincipalID)
	if source == "" || id == "" {
		return fmt.Errorf("principal source and id are required")
	}
	for _, groupID := range request.GroupIDs {
		if groupID == string(access.GroupRoot) && identity.IsOIDCPrincipalSource(source) {
			return fmt.Errorf("OIDC principals cannot be assigned to root")
		}
	}
	prepareAccessAudit(&event, "access.user.groups.replace", "principal", source+"/"+id, request)
	return s.mutations.ReplaceUserGroupAssignmentsWithAudit(ctx, source, id, trimValues(request.GroupIDs), event)
}

func (s AccessService) resolveAccessGroup(ctx context.Context, id string) (access.Group, bool, error) {
	if group, ok := access.BuiltinGroup(access.GroupID(id)); ok {
		return group, true, nil
	}
	stored, err := s.store.GetAccessGroup(ctx, id)
	if err == storage.ErrNotFound {
		return access.Group{}, false, nil
	}
	if err != nil {
		return access.Group{}, false, fmt.Errorf("load access group %s: %w", id, err)
	}
	group := access.Group{ID: access.GroupID(stored.ID), Name: stored.Name, Description: stored.Description, Kind: access.GroupKindCustom, OwnerSource: stored.OwnerSource, OwnerID: stored.OwnerID, ReadOnly: stored.ReadOnly, DefinitionVersion: stored.DefinitionVersion}
	for _, binding := range stored.RoleBindings {
		role, roleErr := s.store.GetAccessRole(ctx, binding.RoleID)
		if roleErr != nil {
			return access.Group{}, false, fmt.Errorf("load access role %s: %w", binding.RoleID, roleErr)
		}
		for _, permission := range role.Permissions {
			for _, capability := range access.CapabilitiesForPermission(access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}) {
				group.Grants = append(group.Grants, access.CapabilityGrant{Capability: capability, ClusterPatterns: binding.ClusterPatterns, ResourcePatterns: binding.ResourcePatterns})
			}
		}
	}
	return group, true, nil
}

func (s AccessService) authorize(ctx context.Context) (storage.AuditEvent, error) {
	if s.store == nil {
		return storage.AuditEvent{}, fmt.Errorf("access storage is unavailable")
	}
	if s.authorizer == nil {
		return storage.AuditEvent{}, fmt.Errorf("access authorizer is unavailable")
	}
	return s.authorizer.AuthorizeAccessManagement(ctx)
}
func prepareAccessAudit(event *storage.AuditEvent, operation, targetType, targetName string, details any) {
	event.Operation = operation
	event.TargetType = targetType
	event.TargetName = targetName
	event.Success = true
	if details != nil {
		if body, err := json.Marshal(details); err == nil {
			event.RequestJSON = string(body)
		}
	}
}
func accessRoleFromStorage(role storage.AccessRole) AccessRole {
	permissions := make([]AccessPermission, 0, len(role.Permissions))
	for _, item := range role.Permissions {
		permissions = append(permissions, AccessPermission{Resource: item.Resource, Action: item.Action})
	}
	return AccessRole{ID: role.ID, Name: role.Name, Description: role.Description, Kind: role.Kind, ReadOnly: role.ReadOnly, DefinitionVersion: role.DefinitionVersion, ArchivedAt: role.ArchivedAt, Permissions: permissions}
}
func storageRoleFromGRPC(role AccessRole) storage.AccessRole {
	permissions := make([]storage.AccessPermission, 0, len(role.Permissions))
	for _, item := range role.Permissions {
		permissions = append(permissions, storage.AccessPermission{Resource: strings.TrimSpace(item.Resource), Action: strings.TrimSpace(item.Action)})
	}
	return storage.AccessRole{ID: strings.TrimSpace(role.ID), Name: strings.TrimSpace(role.Name), Description: strings.TrimSpace(role.Description), Kind: "custom", DefinitionVersion: role.DefinitionVersion, Permissions: permissions}
}
func accessGroupFromStorage(group storage.AccessGroup) AccessGroup {
	bindings := make([]AccessRoleBinding, 0, len(group.RoleBindings))
	for _, item := range group.RoleBindings {
		bindings = append(bindings, AccessRoleBinding{RoleID: item.RoleID, ClusterPatterns: item.ClusterPatterns, ResourcePatterns: item.ResourcePatterns})
	}
	return AccessGroup{ID: group.ID, Name: group.Name, Description: group.Description, Kind: group.Kind, OwnerSource: group.OwnerSource, OwnerID: group.OwnerID, ReadOnly: group.ReadOnly, DefinitionVersion: group.DefinitionVersion, RoleBindings: bindings}
}
func accessGroupFromCore(group access.Group) AccessGroup {
	bindings := make([]AccessRoleBinding, 0, len(group.RoleBindings))
	for _, item := range group.RoleBindings {
		bindings = append(bindings, AccessRoleBinding{RoleID: item.RoleID, ClusterPatterns: item.ClusterPatterns, ResourcePatterns: item.ResourcePatterns})
	}
	return AccessGroup{ID: string(group.ID), Name: group.Name, Description: group.Description, Kind: string(group.Kind), OwnerSource: group.OwnerSource, OwnerID: group.OwnerID, ReadOnly: group.ReadOnly, LocalOnly: group.LocalOnly, DefinitionVersion: group.DefinitionVersion, RoleBindings: bindings}
}
func storageGroupFromGRPC(group AccessGroup) storage.AccessGroup {
	bindings := make([]storage.AccessRoleBinding, 0, len(group.RoleBindings))
	for _, item := range group.RoleBindings {
		bindings = append(bindings, storage.AccessRoleBinding{RoleID: strings.TrimSpace(item.RoleID), ClusterPatterns: trimValues(item.ClusterPatterns), ResourcePatterns: trimValues(item.ResourcePatterns)})
	}
	return storage.AccessGroup{ID: strings.TrimSpace(group.ID), Name: strings.TrimSpace(group.Name), Description: strings.TrimSpace(group.Description), Kind: "custom", DefinitionVersion: group.DefinitionVersion, RoleBindings: bindings}
}
func trimValues(values []string) []string {
	result := make([]string, 0, len(values))
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			result = append(result, value)
		}
	}
	return result
}
