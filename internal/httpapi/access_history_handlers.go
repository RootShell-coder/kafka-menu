package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type accessDefinitionHistoryStore interface {
	ListAccessRoleVersions(context.Context, string) ([]storage.AccessRoleVersion, error)
	ListAccessGroupVersions(context.Context, string) ([]storage.AccessGroupVersion, error)
}

type auditedAccessDefinitionHistoryStore interface {
	RestoreAccessRoleVersionWithAudit(context.Context, string, int, storage.AuditEvent) error
	RestoreAccessGroupVersionWithAudit(context.Context, string, int, storage.AuditEvent) error
}

type accessVersionRestoreRequest struct {
	Confirmation string `json:"confirmation"`
}

type accessRoleVersionRow struct {
	Version     int             `json:"version"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Permissions []PermissionRow `json:"permissions"`
	RecordedAt  string          `json:"recorded_at"`
}

type accessRoleVersionsResponse struct {
	ServerTime time.Time              `json:"server_time"`
	Versions   []accessRoleVersionRow `json:"versions"`
	Total      int                    `json:"total"`
}

type accessGroupVersionRow struct {
	Version      int              `json:"version"`
	Name         string           `json:"name"`
	Description  string           `json:"description"`
	RoleBindings []RoleBindingRow `json:"role_bindings"`
	RecordedAt   string           `json:"recorded_at"`
}

type accessGroupVersionsResponse struct {
	ServerTime time.Time               `json:"server_time"`
	Versions   []accessGroupVersionRow `json:"versions"`
	Total      int                     `json:"total"`
}

func (s Server) handleAccessRoleHistoryPath(w http.ResponseWriter, r *http.Request, parts []string) bool {
	if len(parts) == 2 && parts[0] != "" && parts[1] == "versions" {
		s.listAccessRoleVersions(w, r, parts[0])
		return true
	}
	if len(parts) == 4 && parts[0] != "" && parts[1] == "versions" && parts[3] == "restore" {
		s.restoreAccessRoleVersion(w, r, parts[0], parts[2])
		return true
	}
	return false
}

func (s Server) handleAccessGroupHistoryPath(w http.ResponseWriter, r *http.Request, parts []string) bool {
	if len(parts) == 2 && parts[0] != "" && parts[1] == "versions" {
		s.listAccessGroupVersions(w, r, parts[0])
		return true
	}
	if len(parts) == 4 && parts[0] != "" && parts[1] == "versions" && parts[3] == "restore" {
		s.restoreAccessGroupVersion(w, r, parts[0], parts[2])
		return true
	}
	return false
}

func (s Server) listAccessRoleVersions(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	repository, ok := s.access.(accessDefinitionHistoryStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "history_storage_unavailable", "access history is unavailable")
		return
	}
	versions, err := repository.ListAccessRoleVersions(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list role versions failed")
		return
	}
	rows := make([]accessRoleVersionRow, 0, len(versions))
	for _, version := range versions {
		rows = append(rows, accessRoleVersionRow{
			Version: version.Version, Name: version.Name, Description: version.Description,
			Permissions: permissionRows(version.Permissions), RecordedAt: version.RecordedAt,
		})
	}
	writeJSON(w, http.StatusOK, accessRoleVersionsResponse{ServerTime: time.Now().UTC(), Versions: rows, Total: len(rows)})
}

func (s Server) listAccessGroupVersions(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	if !allowReadMethod(w, r) {
		return
	}
	repository, ok := s.access.(accessDefinitionHistoryStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "history_storage_unavailable", "access history is unavailable")
		return
	}
	versions, err := repository.ListAccessGroupVersions(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list Role Set versions failed")
		return
	}
	rows := make([]accessGroupVersionRow, 0, len(versions))
	for _, version := range versions {
		rows = append(rows, accessGroupVersionRow{
			Version: version.Version, Name: version.Name, Description: version.Description,
			RoleBindings: roleBindingRows(storageAccessRoleBindings(version.RoleBindings)), RecordedAt: version.RecordedAt,
		})
	}
	writeJSON(w, http.StatusOK, accessGroupVersionsResponse{ServerTime: time.Now().UTC(), Versions: rows, Total: len(rows)})
}

func (s Server) restoreAccessRoleVersion(w http.ResponseWriter, r *http.Request, id, rawVersion string) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	version, request, ok := readAccessVersionRestore(w, r, "ROLE", id, rawVersion)
	if !ok {
		return
	}
	mutations, ok := s.accessMutations.(auditedAccessDefinitionHistoryStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "history_storage_unavailable", "access history restore is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.role.version.restore", "role", id, request, true, "")
	if err := mutations.RestoreAccessRoleVersionWithAudit(r.Context(), id, version, event); err != nil {
		writeAccessRestoreError(w, err)
		return
	}
	role, err := s.access.(accessRoleStore).GetAccessRole(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load restored role failed")
		return
	}
	writeJSON(w, http.StatusOK, RoleResponse{ServerTime: time.Now().UTC(), Role: roleRow(role)})
}

func (s Server) restoreAccessGroupVersion(w http.ResponseWriter, r *http.Request, id, rawVersion string) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	version, request, ok := readAccessVersionRestore(w, r, "ROLE SET", id, rawVersion)
	if !ok {
		return
	}
	mutations, ok := s.accessMutations.(auditedAccessDefinitionHistoryStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "history_storage_unavailable", "access history restore is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.role_set.version.restore", "role_set", id, request, true, "")
	if err := mutations.RestoreAccessGroupVersionWithAudit(r.Context(), id, version, event); err != nil {
		writeAccessRestoreError(w, err)
		return
	}
	group, err := s.access.GetAccessGroup(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load restored Role Set failed")
		return
	}
	writeJSON(w, http.StatusOK, GroupResponse{ServerTime: time.Now().UTC(), Group: groupRow(storageAccessGroup(group))})
}

func readAccessVersionRestore(w http.ResponseWriter, r *http.Request, kind, id, rawVersion string) (int, accessVersionRestoreRequest, bool) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return 0, accessVersionRestoreRequest{}, false
	}
	version, err := strconv.Atoi(rawVersion)
	if err != nil || version < 1 {
		writeAPIError(w, http.StatusBadRequest, "invalid_version", "positive version is required")
		return 0, accessVersionRestoreRequest{}, false
	}
	var request accessVersionRestoreRequest
	if !readJSON(w, r, &request) {
		return 0, request, false
	}
	required := fmt.Sprintf("RESTORE %s %s VERSION %d", kind, id, version)
	if request.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_required", "type exactly: "+required)
		return 0, request, false
	}
	return version, request, true
}

func writeAccessRestoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusNotFound, "not_found", "access definition or version not found")
		return
	}
	if errors.Is(err, storage.ErrAccessRoleImmutable) {
		writeAPIError(w, http.StatusConflict, "immutable", "access definition is immutable")
		return
	}
	writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "restore access version with audit failed")
}

func permissionRows(permissions []storage.AccessPermission) []PermissionRow {
	rows := make([]PermissionRow, 0, len(permissions))
	for _, permission := range permissions {
		rows = append(rows, PermissionRow{Resource: permission.Resource, Action: permission.Action})
	}
	return rows
}
