package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type accessRoleStore interface {
	ListAccessRoles(context.Context) ([]storage.AccessRole, error)
	GetAccessRole(context.Context, string) (storage.AccessRole, error)
}
type auditedRoleStore interface {
	UpsertAccessRoleWithAudit(context.Context, storage.AccessRole, storage.AuditEvent) error
	DeleteAccessRoleWithAudit(context.Context, string, storage.AuditEvent) error
}
type accessRoleUsageStore interface {
	GetAccessRoleUsage(context.Context, string) (storage.AccessRoleUsage, error)
}
type auditedRoleArchiveStore interface {
	ArchiveAccessRoleWithAudit(context.Context, string, storage.AuditEvent) error
}
type auditedUserGroupsStore interface {
	ReplaceUserGroupAssignmentsWithAudit(context.Context, string, string, []string, storage.AuditEvent) error
}

func (s Server) handleAccessRoles(w http.ResponseWriter, r *http.Request) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	repository, ok := s.access.(accessRoleStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "role_storage_unavailable", "role storage is unavailable")
		return
	}
	pathID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/access/roles"), "/")
	if parts := strings.Split(pathID, "/"); s.handleAccessRoleHistoryPath(w, r, parts) {
		return
	}
	if parts := strings.Split(pathID, "/"); len(parts) == 2 {
		s.handleAccessRoleLifecycle(w, r, repository, parts[0], parts[1])
		return
	}
	if strings.Contains(pathID, "/") {
		writeAPIError(w, http.StatusNotFound, "not_found", "role not found")
		return
	}
	if pathID == "" {
		switch r.Method {
		case http.MethodGet:
			roles, err := repository.ListAccessRoles(r.Context())
			if err != nil {
				writeAPIError(w, 500, "storage_error", "list roles failed")
				return
			}
			rows := make([]RoleRow, 0, len(roles))
			for _, role := range roles {
				rows = append(rows, roleRow(role))
			}
			writeJSON(w, 200, RolesResponse{ServerTime: time.Now().UTC(), Roles: rows, Total: len(rows)})
		case http.MethodPost:
			s.handleUpsertAccessRole(w, r, "")
		default:
			w.Header().Set("Allow", "GET, POST")
			writeAPIError(w, 405, "method_not_allowed", "method not allowed")
		}
		return
	}
	switch r.Method {
	case http.MethodGet:
		role, err := repository.GetAccessRole(r.Context(), pathID)
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, 404, "not_found", "role not found")
			return
		}
		if err != nil {
			writeAPIError(w, 500, "storage_error", "load role failed")
			return
		}
		writeJSON(w, 200, RoleResponse{ServerTime: time.Now().UTC(), Role: roleRow(role)})
	case http.MethodPut:
		s.handleUpsertAccessRole(w, r, pathID)
	case http.MethodDelete:
		mutations, ok := s.accessMutations.(auditedRoleStore)
		if !ok {
			writeAPIError(w, 503, "audited_storage_unavailable", "audited role storage is unavailable")
			return
		}
		event := s.accessAuditEvent(r, "access.role.delete", "role", pathID, nil, true, "")
		if err := mutations.DeleteAccessRoleWithAudit(r.Context(), pathID, event); err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				writeAPIError(w, 404, "not_found", "editable role not found")
			} else if errors.Is(err, storage.ErrAccessRoleInUse) {
				writeAPIError(w, http.StatusConflict, "role_in_use", "role is used by role sets; preview usage and archive it instead")
			} else {
				writeAPIError(w, 500, "audited_mutation_failed", "delete role with audit failed")
			}
			return
		}
		w.WriteHeader(204)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, 405, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleUpsertAccessRole(w http.ResponseWriter, r *http.Request, pathID string) {
	var request AccessRoleRequest
	if !readJSON(w, r, &request) {
		return
	}
	role := storageRoleFromRequest(request, pathID)
	for _, permission := range role.Permissions {
		candidate := access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}
		if !access.IsSupportedPermission(candidate) {
			writeAPIError(w, http.StatusBadRequest, "invalid_role", "unsupported role permission: "+permission.Resource+":"+permission.Action)
			return
		}
	}
	mutations, ok := s.accessMutations.(auditedRoleStore)
	if !ok {
		writeAPIError(w, 503, "audited_storage_unavailable", "audited role storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.role.upsert", "role", role.ID, request, true, "")
	if err := mutations.UpsertAccessRoleWithAudit(r.Context(), role, event); err != nil {
		if errors.Is(err, storage.ErrAccessDefinitionConflict) {
			writeAPIError(w, http.StatusConflict, "concurrent_update", "role changed after this editor was opened; reload and review the diff")
			return
		}
		if errors.Is(err, storage.ErrAccessRoleImmutable) {
			writeAPIError(w, http.StatusConflict, "role_immutable", "builtin or archived role is immutable")
			return
		}
		writeAPIError(w, 400, "invalid_role", err.Error())
		return
	}
	stored, err := s.access.(accessRoleStore).GetAccessRole(r.Context(), role.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load saved role failed")
		return
	}
	writeJSON(w, 200, RoleResponse{ServerTime: time.Now().UTC(), Role: roleRow(stored)})
}

func (s Server) handleAccessUserGroups(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", "PUT")
		writeAPIError(w, 405, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	tail := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/access/users/"), "/")
	parts := strings.Split(tail, "/")
	if len(parts) != 3 || parts[2] != "groups" {
		writeAPIError(w, 404, "not_found", "user groups path not found")
		return
	}
	var request UserGroupsRequest
	if !readJSON(w, r, &request) {
		return
	}
	groupIDs := trimStrings(request.GroupIDs)
	for _, groupID := range groupIDs {
		if identity.IsOIDCPrincipalSource(parts[0]) && groupID == string(access.GroupRoot) {
			writeAPIError(w, 400, "invalid_user_groups", "OIDC principals cannot be assigned to the local root group")
			return
		}
		if _, found, err := s.accessGroup(r.Context(), groupID); err != nil {
			writeAPIError(w, 500, "access_group_failed", "access group is unavailable")
			return
		} else if !found {
			writeAPIError(w, 400, "invalid_user_groups", "group was not found: "+groupID)
			return
		}
	}
	mutations, ok := s.accessMutations.(auditedUserGroupsStore)
	if !ok {
		writeAPIError(w, 503, "audited_storage_unavailable", "audited user group storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.user.groups.replace", "principal", parts[0]+"/"+parts[1], request, true, "")
	if err := mutations.ReplaceUserGroupAssignmentsWithAudit(r.Context(), parts[0], parts[1], groupIDs, event); err != nil {
		writeAPIError(w, 400, "invalid_user_groups", err.Error())
		return
	}
	w.WriteHeader(204)
}
