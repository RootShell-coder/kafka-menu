package httpapi

import (
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type accessDiffRequest struct {
	Role    *AccessRoleRequest  `json:"role,omitempty"`
	RoleSet *AccessGroupRequest `json:"role_set,omitempty"`
}

type accessDiffPrincipal struct {
	Source string `json:"source"`
	ID     string `json:"id"`
}

type accessDiffResponse struct {
	ServerTime         time.Time             `json:"server_time"`
	Added              []string              `json:"added"`
	Removed            []string              `json:"removed"`
	AffectedPrincipals []accessDiffPrincipal `json:"affected_principals"`
	DangerousExpansion bool                  `json:"dangerous_expansion"`
	Warnings           []string              `json:"warnings"`
}

func (s Server) handleAccessRoleDiff(w http.ResponseWriter, r *http.Request) {
	if !s.prepareAccessDiff(w, r) {
		return
	}
	var request accessDiffRequest
	if !readJSON(w, r, &request) || request.Role == nil {
		return
	}
	proposed := storageRoleFromRequest(*request.Role, "")
	current := storage.AccessRole{}
	if proposed.ID != "" {
		role, err := s.access.(accessRoleStore).GetAccessRole(r.Context(), proposed.ID)
		if err == nil {
			current = role
		} else if !errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusInternalServerError, "storage_error", "load current role failed")
			return
		}
	}
	added, removed := stringSetDiff(permissionKeys(proposed.Permissions), permissionKeys(current.Permissions))
	affected, err := s.principalsAffectedByRole(r, proposed.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load affected users failed")
		return
	}
	dangerous := roleAddsDangerousPermission(proposed.Permissions, current.Permissions)
	warnings := []string{}
	if dangerous {
		warnings = append(warnings, "The role adds a dangerous or writable permission")
	}
	writeJSON(w, http.StatusOK, accessDiffResponse{ServerTime: time.Now().UTC(), Added: added, Removed: removed, AffectedPrincipals: affected, DangerousExpansion: dangerous, Warnings: warnings})
}

func (s Server) handleAccessRoleSetDiff(w http.ResponseWriter, r *http.Request) {
	if !s.prepareAccessDiff(w, r) {
		return
	}
	var request accessDiffRequest
	if !readJSON(w, r, &request) || request.RoleSet == nil {
		return
	}
	proposed := storageGroupFromRequest(*request.RoleSet, "")
	current := storage.AccessGroup{}
	if proposed.ID != "" {
		group, err := s.access.GetAccessGroup(r.Context(), proposed.ID)
		if err == nil {
			current = group
		} else if !errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusInternalServerError, "storage_error", "load current Role Set failed")
			return
		}
	}
	added, removed := stringSetDiff(bindingKeys(proposed.RoleBindings), bindingKeys(current.RoleBindings))
	affected, err := s.principalsAssignedToRoleSets(r, map[string]struct{}{proposed.ID: struct{}{}})
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load affected users failed")
		return
	}
	dangerous := roleSetWidensScope(proposed.RoleBindings, current.RoleBindings)
	warnings := []string{}
	if dangerous {
		warnings = append(warnings, "The Role Set adds a role or widens a cluster/resource scope")
	}
	writeJSON(w, http.StatusOK, accessDiffResponse{ServerTime: time.Now().UTC(), Added: added, Removed: removed, AffectedPrincipals: affected, DangerousExpansion: dangerous, Warnings: warnings})
}

func (s Server) prepareAccessDiff(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return false
	}
	return s.requireAccessStore(w) && s.requireUserAdmin(w, r)
}

func (s Server) principalsAffectedByRole(r *http.Request, roleID string) ([]accessDiffPrincipal, error) {
	groups, err := s.access.ListAccessGroups(r.Context())
	if err != nil {
		return nil, err
	}
	ids := map[string]struct{}{}
	for _, group := range groups {
		for _, binding := range group.RoleBindings {
			if binding.RoleID == roleID {
				ids[group.ID] = struct{}{}
			}
		}
	}
	return s.principalsAssignedToRoleSets(r, ids)
}

func (s Server) principalsAssignedToRoleSets(r *http.Request, roleSetIDs map[string]struct{}) ([]accessDiffPrincipal, error) {
	assignments, err := s.access.ListUserGroupAssignments(r.Context())
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	result := make([]accessDiffPrincipal, 0)
	for _, assignment := range assignments {
		if _, included := roleSetIDs[assignment.GroupID]; !included {
			continue
		}
		key := assignment.PrincipalSource + "\x00" + assignment.PrincipalID
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, accessDiffPrincipal{Source: assignment.PrincipalSource, ID: assignment.PrincipalID})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Source+result[i].ID < result[j].Source+result[j].ID })
	return result, nil
}

func permissionKeys(permissions []storage.AccessPermission) []string {
	result := make([]string, 0, len(permissions))
	for _, permission := range permissions {
		result = append(result, permission.Resource+":"+permission.Action)
	}
	return result
}

func bindingKeys(bindings []storage.AccessRoleBinding) []string {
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

func stringSetDiff(proposed, current []string) ([]string, []string) {
	proposedSet, currentSet := map[string]struct{}{}, map[string]struct{}{}
	for _, value := range proposed {
		proposedSet[value] = struct{}{}
	}
	for _, value := range current {
		currentSet[value] = struct{}{}
	}
	added, removed := []string{}, []string{}
	for value := range proposedSet {
		if _, exists := currentSet[value]; !exists {
			added = append(added, value)
		}
	}
	for value := range currentSet {
		if _, exists := proposedSet[value]; !exists {
			removed = append(removed, value)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

func roleAddsDangerousPermission(proposed, current []storage.AccessPermission) bool {
	currentSet := map[string]struct{}{}
	for _, key := range permissionKeys(current) {
		currentSet[key] = struct{}{}
	}
	for _, permission := range proposed {
		if _, exists := currentSet[permission.Resource+":"+permission.Action]; exists {
			continue
		}
		for _, capability := range access.CapabilitiesForPermission(access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}) {
			if info, ok := access.LookupCapability(capability); ok && (info.Dangerous || info.RequiresWritableCluster) {
				return true
			}
		}
	}
	return false
}

func roleSetWidensScope(proposed, current []storage.AccessRoleBinding) bool {
	currentByRole := map[string]storage.AccessRoleBinding{}
	for _, binding := range current {
		currentByRole[binding.RoleID] = binding
	}
	for _, binding := range proposed {
		previous, exists := currentByRole[binding.RoleID]
		if !exists || scopeIsWider(binding.ClusterPatterns, previous.ClusterPatterns) || scopeIsWider(binding.ResourcePatterns, previous.ResourcePatterns) {
			return true
		}
	}
	return false
}

func scopeIsWider(proposed, current []string) bool {
	if len(proposed) == 0 {
		return len(current) > 0
	}
	if len(current) == 0 {
		return false
	}
	currentSet := map[string]struct{}{}
	for _, value := range current {
		currentSet[value] = struct{}{}
	}
	for _, value := range proposed {
		if _, exists := currentSet[value]; !exists {
			return true
		}
	}
	return false
}
