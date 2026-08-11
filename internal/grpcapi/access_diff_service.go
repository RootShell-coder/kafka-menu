package grpcapi

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s AccessService) DiffRole(ctx context.Context, request DiffAccessRoleRequest) (AccessDefinitionDiff, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return AccessDefinitionDiff{}, err
	}
	proposed := storageRoleFromGRPC(request.Role)
	current := storage.AccessRole{}
	if proposed.ID != "" {
		stored, err := s.store.GetAccessRole(ctx, proposed.ID)
		if err == nil {
			current = stored
		} else if err != storage.ErrNotFound {
			return AccessDefinitionDiff{}, fmt.Errorf("get current access role: %w", err)
		}
	}
	added, removed := accessStringDiff(accessPermissionKeys(proposed.Permissions), accessPermissionKeys(current.Permissions))
	affected, err := s.principalsAffectedByRole(ctx, proposed.ID)
	if err != nil {
		return AccessDefinitionDiff{}, err
	}
	dangerous := addsDangerousAccessPermission(proposed.Permissions, current.Permissions)
	warnings := []string{}
	if dangerous {
		warnings = append(warnings, "The role adds a dangerous or writable permission")
	}
	return AccessDefinitionDiff{Added: added, Removed: removed, AffectedPrincipals: affected, DangerousExpansion: dangerous, Warnings: warnings}, nil
}

func (s AccessService) DiffGroup(ctx context.Context, request DiffAccessGroupRequest) (AccessDefinitionDiff, error) {
	ctx, cancel := s.accessQueryContext(ctx, request.Timeout)
	defer cancel()
	if _, err := s.authorize(ctx); err != nil {
		return AccessDefinitionDiff{}, err
	}
	proposed := storageGroupFromGRPC(request.Group)
	current := storage.AccessGroup{}
	if proposed.ID != "" {
		stored, err := s.store.GetAccessGroup(ctx, proposed.ID)
		if err == nil {
			current = stored
		} else if err != storage.ErrNotFound {
			return AccessDefinitionDiff{}, fmt.Errorf("get current Role Set: %w", err)
		}
	}
	added, removed := accessStringDiff(accessBindingKeys(proposed.RoleBindings), accessBindingKeys(current.RoleBindings))
	affected, err := s.principalsAssignedToGroups(ctx, map[string]bool{proposed.ID: true})
	if err != nil {
		return AccessDefinitionDiff{}, err
	}
	dangerous := accessGroupWidensScope(proposed.RoleBindings, current.RoleBindings)
	warnings := []string{}
	if dangerous {
		warnings = append(warnings, "The Role Set adds a role or widens a cluster/resource scope")
	}
	return AccessDefinitionDiff{Added: added, Removed: removed, AffectedPrincipals: affected, DangerousExpansion: dangerous, Warnings: warnings}, nil
}

func (s AccessService) principalsAffectedByRole(ctx context.Context, roleID string) ([]AccessPrincipalRef, error) {
	groups, err := s.store.ListAccessGroups(ctx)
	if err != nil {
		return nil, fmt.Errorf("list Role Sets: %w", err)
	}
	ids := map[string]bool{}
	for _, group := range groups {
		for _, binding := range group.RoleBindings {
			if binding.RoleID == roleID {
				ids[group.ID] = true
			}
		}
	}
	return s.principalsAssignedToGroups(ctx, ids)
}

func (s AccessService) principalsAssignedToGroups(ctx context.Context, ids map[string]bool) ([]AccessPrincipalRef, error) {
	assignments, err := s.store.ListUserGroupAssignments(ctx)
	if err != nil {
		return nil, fmt.Errorf("list access assignments: %w", err)
	}
	seen := map[string]bool{}
	result := []AccessPrincipalRef{}
	for _, assignment := range assignments {
		key := assignment.PrincipalSource + "\x00" + assignment.PrincipalID
		if !ids[assignment.GroupID] || seen[key] {
			continue
		}
		seen[key] = true
		result = append(result, AccessPrincipalRef{Source: assignment.PrincipalSource, ID: assignment.PrincipalID})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Source+"\x00"+result[i].ID < result[j].Source+"\x00"+result[j].ID
	})
	return result, nil
}

func accessPermissionKeys(permissions []storage.AccessPermission) []string {
	result := make([]string, 0, len(permissions))
	for _, permission := range permissions {
		result = append(result, permission.Resource+":"+permission.Action)
	}
	return result
}

func accessBindingKeys(bindings []storage.AccessRoleBinding) []string {
	result := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		clusters := append([]string(nil), binding.ClusterPatterns...)
		resources := append([]string(nil), binding.ResourcePatterns...)
		sort.Strings(clusters)
		sort.Strings(resources)
		result = append(result, binding.RoleID+" clusters=["+strings.Join(clusters, ",")+"] resources=["+strings.Join(resources, ",")+"]")
	}
	return result
}

func accessStringDiff(proposed, current []string) ([]string, []string) {
	proposedSet, currentSet := map[string]bool{}, map[string]bool{}
	for _, value := range proposed {
		proposedSet[value] = true
	}
	for _, value := range current {
		currentSet[value] = true
	}
	added, removed := []string{}, []string{}
	for value := range proposedSet {
		if !currentSet[value] {
			added = append(added, value)
		}
	}
	for value := range currentSet {
		if !proposedSet[value] {
			removed = append(removed, value)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

func addsDangerousAccessPermission(proposed, current []storage.AccessPermission) bool {
	currentSet := map[string]bool{}
	for _, key := range accessPermissionKeys(current) {
		currentSet[key] = true
	}
	for _, permission := range proposed {
		if currentSet[permission.Resource+":"+permission.Action] {
			continue
		}
		candidate := access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}
		for _, capability := range access.CapabilitiesForPermission(candidate) {
			if info, ok := access.LookupCapability(capability); ok && (info.Dangerous || info.RequiresWritableCluster) {
				return true
			}
		}
	}
	return false
}

func accessGroupWidensScope(proposed, current []storage.AccessRoleBinding) bool {
	currentByRole := map[string]storage.AccessRoleBinding{}
	for _, binding := range current {
		currentByRole[binding.RoleID] = binding
	}
	for _, binding := range proposed {
		previous, exists := currentByRole[binding.RoleID]
		if !exists || accessScopeIsWider(binding.ClusterPatterns, previous.ClusterPatterns) || accessScopeIsWider(binding.ResourcePatterns, previous.ResourcePatterns) {
			return true
		}
	}
	return false
}

func accessScopeIsWider(proposed, current []string) bool {
	if len(proposed) == 0 {
		return len(current) > 0
	}
	if len(current) == 0 {
		return false
	}
	currentSet := map[string]bool{}
	for _, value := range current {
		currentSet[value] = true
	}
	for _, value := range proposed {
		if !currentSet[value] {
			return true
		}
	}
	return false
}
