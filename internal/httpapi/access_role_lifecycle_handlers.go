package httpapi

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type accessRoleCloneRequest struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type accessRoleArchiveRequest struct {
	Confirmation string `json:"confirmation"`
}

func (s Server) handleAccessRoleLifecycle(w http.ResponseWriter, r *http.Request, repository accessRoleStore, id, action string) {
	switch action {
	case "usage":
		if r.Method != http.MethodGet {
			writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		s.handleAccessRoleUsage(w, r, repository, id)
	case "clone":
		if r.Method != http.MethodPost {
			writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		s.handleCloneAccessRole(w, r, repository, id)
	case "archive":
		if r.Method != http.MethodPost {
			writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		s.handleArchiveAccessRole(w, r, repository, id)
	default:
		writeAPIError(w, http.StatusNotFound, "not_found", "role operation not found")
	}
}

func (s Server) handleAccessRoleUsage(w http.ResponseWriter, r *http.Request, repository accessRoleStore, id string) {
	role, err := repository.GetAccessRole(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusNotFound, "not_found", "role not found")
		return
	}
	usageStore, ok := s.access.(accessRoleUsageStore)
	if err != nil || !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "role_usage_unavailable", "role usage is unavailable")
		return
	}
	usage, err := usageStore.GetAccessRoleUsage(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load role usage failed")
		return
	}
	writeJSON(w, http.StatusOK, RoleUsageResponse{ServerTime: time.Now().UTC(), Role: roleRow(role), RoleSetIDs: usage.RoleSetIDs, Total: len(usage.RoleSetIDs)})
}

func (s Server) handleCloneAccessRole(w http.ResponseWriter, r *http.Request, repository accessRoleStore, id string) {
	source, err := repository.GetAccessRole(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusNotFound, "not_found", "source role not found")
		return
	}
	var request accessRoleCloneRequest
	if !readJSON(w, r, &request) {
		return
	}
	target := storage.AccessRole{ID: strings.TrimSpace(request.ID), Name: strings.TrimSpace(request.Name), Description: strings.TrimSpace(request.Description), Kind: "custom", Permissions: append([]storage.AccessPermission(nil), source.Permissions...)}
	mutations, ok := s.accessMutations.(auditedRoleStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited role storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.role.clone", "role", target.ID, map[string]string{"source_id": id, "target_id": target.ID}, true, "")
	if err := mutations.UpsertAccessRoleWithAudit(r.Context(), target, event); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_role", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, RoleResponse{ServerTime: time.Now().UTC(), Role: roleRow(target)})
}

func (s Server) handleArchiveAccessRole(w http.ResponseWriter, r *http.Request, repository accessRoleStore, id string) {
	role, err := repository.GetAccessRole(r.Context(), id)
	if err != nil || role.Kind != "custom" || role.ReadOnly || role.ArchivedAt != "" {
		writeAPIError(w, http.StatusNotFound, "not_found", "active custom role not found")
		return
	}
	var request accessRoleArchiveRequest
	if !readJSON(w, r, &request) {
		return
	}
	if request.Confirmation != "ARCHIVE ROLE "+id {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match ARCHIVE ROLE "+id)
		return
	}
	mutations, ok := s.accessMutations.(auditedRoleArchiveStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited role archive storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.role.archive", "role", id, map[string]string{"role_id": id}, true, "")
	if err := mutations.ArchiveAccessRoleWithAudit(r.Context(), id, event); err != nil {
		writeAPIError(w, http.StatusBadRequest, "role_archive_failed", err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
