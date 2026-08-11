package grpcapi

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s AccessService) ListRoles(ctx context.Context, request ListRolesRequest) (ListRolesResponse, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Page.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return ListRolesResponse{}, err
	}
	stored, err := s.store.ListAccessRoles(ctx)
	if err != nil {
		return ListRolesResponse{}, fmt.Errorf("list access roles: %w", err)
	}
	roles := make([]AccessRole, 0, len(stored))
	for _, role := range stored {
		row := accessRoleFromStorage(role)
		if matchesAccessRole(row, request.Page.Filter) {
			roles = append(roles, row)
		}
	}
	sortAccessRoles(roles, request.Page.Sort)
	start, end, page, err := pageWindow(request.Page, len(roles), 50, 500)
	if err != nil {
		return ListRolesResponse{}, err
	}
	roles = roles[start:end]
	for index := range roles {
		applyAccessRoleFieldMask(&roles[index], request.Page.FieldMask)
	}
	return ListRolesResponse{Roles: roles, Page: page}, nil
}

func (s AccessService) GetRole(ctx context.Context, request GetAccessRoleRequest) (AccessRole, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return AccessRole{}, err
	}
	role, err := s.store.GetAccessRole(ctx, strings.TrimSpace(request.ID))
	if err != nil {
		return AccessRole{}, fmt.Errorf("get access role: %w", err)
	}
	result := accessRoleFromStorage(role)
	applyAccessRoleFieldMask(&result, request.FieldMask)
	return result, nil
}

func (s AccessService) ListGroups(ctx context.Context, request ListAccessGroupsRequest) (ListAccessGroupsResponse, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Page.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return ListAccessGroupsResponse{}, err
	}
	stored, err := s.store.ListAccessGroups(ctx)
	if err != nil {
		return ListAccessGroupsResponse{}, fmt.Errorf("list access groups: %w", err)
	}
	groups := make([]AccessGroup, 0, len(stored)+4)
	for _, group := range access.BuiltinGroups() {
		groups = append(groups, accessGroupFromCore(group))
	}
	for _, group := range stored {
		groups = append(groups, accessGroupFromStorage(group))
	}
	groups = filterAccessGroups(groups, request.Page.Filter)
	sortAccessGroups(groups, request.Page.Sort)
	start, end, page, err := pageWindow(request.Page, len(groups), 50, 500)
	if err != nil {
		return ListAccessGroupsResponse{}, err
	}
	groups = groups[start:end]
	for index := range groups {
		applyAccessGroupFieldMask(&groups[index], request.Page.FieldMask)
	}
	return ListAccessGroupsResponse{Groups: groups, Page: page}, nil
}

func (s AccessService) GetGroup(ctx context.Context, request GetAccessGroupRequest) (AccessGroup, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return AccessGroup{}, err
	}
	group, found, err := s.resolveAccessGroup(ctx, strings.TrimSpace(request.ID))
	if err != nil {
		return AccessGroup{}, err
	}
	if !found {
		return AccessGroup{}, storage.ErrNotFound
	}
	result := accessGroupFromCore(group)
	applyAccessGroupFieldMask(&result, request.FieldMask)
	return result, nil
}

func (s AccessService) ListUsers(ctx context.Context, request ListAccessUsersRequest) (ListAccessUsersResponse, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Page.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return ListAccessUsersResponse{}, err
	}
	principals, err := s.store.ListIdentityPrincipals(ctx)
	if err != nil {
		return ListAccessUsersResponse{}, fmt.Errorf("list access users: %w", err)
	}
	assignments, err := s.store.ListUserGroupAssignments(ctx)
	if err != nil {
		return ListAccessUsersResponse{}, fmt.Errorf("list access user groups: %w", err)
	}
	groups := assignmentGroupIDs(assignments)
	users := make([]AccessUser, 0, len(principals))
	for _, principal := range principals {
		row := accessUserFromStorage(principal, groups[principal.Source+"\x00"+principal.ID])
		if matchesAccessUser(row, request.Page.Filter) {
			users = append(users, row)
		}
	}
	sortAccessUsers(users, request.Page.Sort)
	start, end, page, err := pageWindow(request.Page, len(users), 50, 500)
	if err != nil {
		return ListAccessUsersResponse{}, err
	}
	users = users[start:end]
	for index := range users {
		applyAccessUserFieldMask(&users[index], request.Page.FieldMask)
	}
	return ListAccessUsersResponse{Users: users, Page: page}, nil
}

func (s AccessService) GetUser(ctx context.Context, request GetAccessUserRequest) (AccessUser, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return AccessUser{}, err
	}
	source, id := strings.TrimSpace(request.PrincipalSource), strings.TrimSpace(request.PrincipalID)
	principal, err := s.store.GetIdentityPrincipal(ctx, source, id)
	if err != nil {
		return AccessUser{}, fmt.Errorf("get access user: %w", err)
	}
	assignments, err := s.store.ListUserGroupAssignmentsForPrincipal(ctx, source, id)
	if err != nil {
		return AccessUser{}, fmt.Errorf("list access user groups: %w", err)
	}
	groupIDs := make([]string, 0, len(assignments))
	for _, assignment := range assignments {
		groupIDs = append(groupIDs, assignment.GroupID)
	}
	result := accessUserFromStorage(principal, groupIDs)
	applyAccessUserFieldMask(&result, request.FieldMask)
	return result, nil
}

func (s AccessService) PreviewEffectiveAccess(ctx context.Context, request PreviewEffectiveAccessRequest) (PreviewEffectiveAccessResponse, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return PreviewEffectiveAccessResponse{}, err
	}
	effective, groupIDs, err := s.effectiveAccessForPrincipal(ctx, request.PrincipalSource, request.PrincipalID)
	if err != nil {
		return PreviewEffectiveAccessResponse{}, err
	}
	target := access.Target{ClusterID: request.ClusterID, Topic: request.Topic, ConsumerGroup: request.ConsumerGroup, SchemaSubject: request.SchemaSubject, KSQLDBObject: request.KSQLDBObject}
	policy := access.ClusterPolicy{ReadOnly: request.ClusterReadOnly, CredentialsMode: access.CredentialsModeReadWrite}
	permissions := make([]EffectivePermission, 0, len(access.CapabilityCatalog()))
	for _, info := range access.CapabilityCatalog() {
		decision := effective.Evaluate(access.EvaluationRequest{Capability: info.Capability, Target: target, ClusterPolicy: policy})
		permission, _ := access.PermissionForCapability(info.Capability)
		permissions = append(permissions, EffectivePermission{Capability: string(info.Capability), Resource: string(permission.Resource), Action: string(permission.Action), Granted: effective.Has(info.Capability), Allowed: decision.Allowed, Code: decision.Code, Reason: decision.Reason})
	}
	return PreviewEffectiveAccessResponse{GroupIDs: groupIDs, Permissions: permissions}, nil
}

func (s AccessService) SimulateAccess(ctx context.Context, request SimulateAccessRequest) (SimulateAccessResponse, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return SimulateAccessResponse{}, err
	}
	capability := access.Capability(strings.TrimSpace(request.Capability))
	if _, ok := access.LookupCapability(capability); !ok {
		return SimulateAccessResponse{}, fmt.Errorf("unknown capability %q", capability)
	}
	effective, _, err := s.effectiveAccessForPrincipal(ctx, request.PrincipalSource, request.PrincipalID)
	if err != nil {
		return SimulateAccessResponse{}, err
	}
	permission, _ := access.PermissionForCapability(capability)
	target := accessTargetForPermission(permission.Resource, request.ClusterID, request.ResourceName)
	decision := effective.Evaluate(access.EvaluationRequest{Capability: capability, Target: target, ClusterPolicy: access.ClusterPolicy{ReadOnly: request.ClusterReadOnly, CredentialsMode: access.CredentialsModeReadWrite}})
	return SimulateAccessResponse{Allowed: decision.Allowed, Granted: effective.Has(capability), Code: decision.Code, Reason: decision.Reason, Capability: string(capability), Resource: string(permission.Resource), Action: string(permission.Action)}, nil
}

func (s AccessService) effectiveAccessForPrincipal(ctx context.Context, source, id string) (access.EffectiveAccess, []string, error) {
	assignments, err := s.store.ListUserGroupAssignmentsForPrincipal(ctx, strings.TrimSpace(source), strings.TrimSpace(id))
	if err != nil {
		return access.EffectiveAccess{}, nil, fmt.Errorf("list effective groups: %w", err)
	}
	combined := access.Group{ID: "effective-preview", Name: "Effective access", Kind: access.GroupKindCustom, ReadOnly: true}
	groupIDs := make([]string, 0, len(assignments))
	for _, assignment := range assignments {
		group, found, err := s.resolveAccessGroup(ctx, assignment.GroupID)
		if err != nil {
			return access.EffectiveAccess{}, nil, err
		}
		if found {
			groupIDs = append(groupIDs, assignment.GroupID)
			combined.Grants = append(combined.Grants, group.Grants...)
		}
	}
	return access.NewEffectiveAccess(combined), groupIDs, nil
}

func (s AccessService) accessQueryContext(ctx context.Context, requested time.Duration) (context.Context, context.CancelFunc) {
	timeout := s.timeout
	if requested > 0 && requested < timeout {
		timeout = requested
	}
	return context.WithTimeout(ctx, timeout)
}
