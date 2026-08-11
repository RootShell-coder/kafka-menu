package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleAccessCapabilities(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	rows := capabilityRows(access.CapabilityCatalog())
	writeJSON(w, http.StatusOK, CapabilityCatalogResponse{
		ServerTime:   time.Now().UTC(),
		Capabilities: rows,
		Total:        len(rows),
	})
}

func (s Server) handleAccessGroups(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/api/v1/access/groups" {
		s.handleAccessGroupPath(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.handleListAccessGroups(w, r)
	case http.MethodPost:
		s.handleUpsertAccessGroup(w, r, "")
	default:
		w.Header().Set("Allow", "GET, POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleListAccessGroups(w http.ResponseWriter, r *http.Request) {
	groups, ok := s.accessGroups(r.Context())
	if !ok {
		writeAPIError(w, http.StatusInternalServerError, "access_groups_failed", "access groups are unavailable")
		return
	}
	rows := groupRows(groups)
	writeJSON(w, http.StatusOK, GroupsResponse{
		ServerTime: time.Now().UTC(),
		Groups:     rows,
		Total:      len(rows),
	})
}

func (s Server) handleUpsertAccessGroup(w http.ResponseWriter, r *http.Request, pathID string) {
	if !s.requireAccessStore(w) {
		return
	}
	if !s.requireUserAdmin(w, r) {
		return
	}
	var request AccessGroupRequest
	if !readJSON(w, r, &request) {
		return
	}
	group := storageGroupFromRequest(request, pathID)
	principal := s.currentPrincipal(r)
	group.OwnerSource = principal.Source
	group.OwnerID = principal.ID
	if err := validateAccessGroupRequest(group); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_group", err.Error())
		_ = s.recordAccessAudit(r, "access.group.upsert", "group", group.ID, request, false, err.Error())
		return
	}
	if len(group.RoleBindings) > 0 {
		roles, ok := s.access.(accessRoleStore)
		if !ok {
			writeAPIError(w, http.StatusServiceUnavailable, "role_storage_unavailable", "role storage is unavailable")
			return
		}
		for _, binding := range group.RoleBindings {
			if _, err := roles.GetAccessRole(r.Context(), binding.RoleID); errors.Is(err, storage.ErrNotFound) {
				writeAPIError(w, http.StatusBadRequest, "invalid_group", "role was not found: "+binding.RoleID)
				return
			} else if err != nil {
				writeAPIError(w, http.StatusInternalServerError, "storage_error", "load role failed")
				return
			}
		}
	}
	if s.accessMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited access storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.group.upsert", "group", group.ID, request, true, "")
	if err := s.accessMutations.UpsertAccessGroupWithAudit(r.Context(), group, event); err != nil {
		if errors.Is(err, storage.ErrAccessDefinitionConflict) {
			writeAPIError(w, http.StatusConflict, "concurrent_update", "Role Set changed after this editor was opened; reload and review the diff")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "save access group with audit failed")
		_ = s.recordAccessAudit(r, "access.group.upsert", "group", group.ID, request, false, err.Error())
		return
	}
	stored, err := s.access.GetAccessGroup(r.Context(), group.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load saved group failed")
		_ = s.recordAccessAudit(r, "access.group.upsert", "group", group.ID, request, false, "load saved group failed")
		return
	}
	writeJSON(w, http.StatusOK, GroupResponse{
		ServerTime: time.Now().UTC(),
		Group:      groupRow(storageAccessGroup(stored)),
	})
}

func (s Server) handleAccessGroupPath(w http.ResponseWriter, r *http.Request) {
	id := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/access/groups/"), "/")
	if parts := strings.Split(id, "/"); s.handleAccessGroupHistoryPath(w, r, parts) {
		return
	}
	if id == "" || strings.Contains(id, "/") {
		writeAPIError(w, http.StatusNotFound, "not_found", "group not found")
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.handleGetAccessGroup(w, r, id)
	case http.MethodPut:
		s.handleUpsertAccessGroup(w, r, id)
	case http.MethodDelete:
		s.handleDeleteAccessGroup(w, r, id)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleGetAccessGroup(w http.ResponseWriter, r *http.Request, id string) {
	group, ok, err := s.accessGroup(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "access_group_failed", "access group is unavailable")
		return
	}
	if !ok {
		writeAPIError(w, http.StatusNotFound, "not_found", "group not found")
		return
	}
	writeJSON(w, http.StatusOK, GroupResponse{
		ServerTime: time.Now().UTC(),
		Group:      groupRow(group),
	})
}

func (s Server) handleDeleteAccessGroup(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireAccessStore(w) {
		return
	}
	if !s.requireUserAdmin(w, r) {
		return
	}
	if _, ok := access.BuiltinGroup(access.GroupID(id)); ok {
		writeAPIError(w, http.StatusBadRequest, "invalid_group", "builtin group cannot be deleted")
		_ = s.recordAccessAudit(r, "access.group.delete", "group", id, nil, false, "builtin group cannot be deleted")
		return
	}
	if s.accessMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited access storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "access.group.delete", "group", id, nil, true, "")
	if err := s.accessMutations.DeleteAccessGroupWithAudit(r.Context(), id, event); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "group not found")
			_ = s.recordAccessAudit(r, "access.group.delete", "group", id, nil, false, "group not found")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "invalid_group", err.Error())
		_ = s.recordAccessAudit(r, "access.group.delete", "group", id, nil, false, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) handleEffectiveAccess(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	principal, ok := s.effectiveAccessPrincipal(w, r)
	if !ok {
		return
	}
	group, err := s.effectiveGroup(r.Context(), principal)
	if errors.Is(err, storage.ErrNotFound) && r.URL.Query().Get("source") != "" {
		group = access.Group{
			ID:       access.GroupID("effective:" + principal.Source + ":" + principal.ID),
			Name:     "No access profiles assigned",
			Kind:     access.GroupKindCustom,
			ReadOnly: true,
		}
		err = nil
	}
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return
	}
	effective := access.NewEffectiveAccess(group)
	cluster := s.activeCluster(r.Context()).Kafka
	policy := access.ClusterPolicy{
		ReadOnly:        cluster.ReadOnly,
		CredentialsMode: access.CredentialsModeReadWrite,
	}
	target := access.Target{ClusterID: cluster.ID}
	rows := effectiveCapabilityRows(effective, policy, target)
	writeJSON(w, http.StatusOK, EffectiveAccessResponse{
		ServerTime:   time.Now().UTC(),
		Principal:    PrincipalRow{ID: principal.ID, Source: principal.Source},
		Group:        groupRow(group),
		Capabilities: rows,
		Cluster: EffectiveAccessClusterPolicy{
			ID:              cluster.ID,
			Name:            cluster.Name,
			ReadOnly:        cluster.ReadOnly,
			CredentialsMode: string(policy.CredentialsMode),
		},
		Total: len(rows),
	})
}

func (s Server) effectiveAccessPrincipal(w http.ResponseWriter, r *http.Request) (accessPrincipal, bool) {
	current := s.currentPrincipal(r)
	source := strings.TrimSpace(r.URL.Query().Get("source"))
	principalID := strings.TrimSpace(r.URL.Query().Get("principal_id"))
	if source == "" && principalID == "" {
		return current, true
	}
	if source == "" || principalID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_principal", "source and principal_id query parameters are required together")
		return accessPrincipal{}, false
	}
	requested := accessPrincipal{Source: source, ID: principalID}
	if samePrincipal(requested, current) {
		return requested, true
	}
	if !s.requireUserAdmin(w, r) {
		return accessPrincipal{}, false
	}
	return requested, true
}

type accessPrincipal struct {
	Source    string
	ID        string
	Username  string
	Email     string
	SessionID string
}

func samePrincipal(left, right accessPrincipal) bool {
	return left.Source == right.Source && left.ID == right.ID
}

func (s Server) currentPrincipal(r *http.Request) accessPrincipal {
	if principal, ok := principalFromContext(r.Context()); ok {
		return principal
	}
	if principal, ok := s.resolvePrincipal(r); ok {
		return principal
	}
	return accessPrincipal{Source: "local", ID: "local-admin"}
}

func (s Server) accessGroups(ctx context.Context) ([]access.Group, bool) {
	groups := access.BuiltinGroups()
	if s.access == nil {
		return groups, true
	}
	customGroups, err := s.access.ListAccessGroups(ctx)
	if err != nil {
		return nil, false
	}
	for _, group := range customGroups {
		expanded, err := s.expandStorageAccessGroup(ctx, group)
		if err != nil {
			return nil, false
		}
		groups = append(groups, expanded)
	}
	return groups, true
}

func (s Server) accessGroup(ctx context.Context, id string) (access.Group, bool, error) {
	if group, ok := access.BuiltinGroup(access.GroupID(id)); ok {
		return group, true, nil
	}
	if s.access == nil {
		return access.Group{}, false, nil
	}
	group, err := s.access.GetAccessGroup(ctx, id)
	if errors.Is(err, storage.ErrNotFound) {
		return access.Group{}, false, nil
	}
	if err != nil {
		return access.Group{}, false, err
	}
	expanded, err := s.expandStorageAccessGroup(ctx, group)
	if err != nil {
		return access.Group{}, false, err
	}
	return expanded, true, nil
}

func (s Server) expandStorageAccessGroup(ctx context.Context, stored storage.AccessGroup) (access.Group, error) {
	group := storageAccessGroup(stored)
	if len(stored.RoleBindings) == 0 {
		return group, nil
	}
	repository, ok := s.access.(accessRoleStore)
	if !ok {
		return access.Group{}, fmt.Errorf("role storage is unavailable")
	}
	for _, binding := range stored.RoleBindings {
		role, err := repository.GetAccessRole(ctx, binding.RoleID)
		if err != nil {
			return access.Group{}, fmt.Errorf("load role %s: %w", binding.RoleID, err)
		}
		for _, permission := range role.Permissions {
			for _, capability := range access.CapabilitiesForPermission(access.Permission{Resource: access.Resource(permission.Resource), Action: access.Action(permission.Action)}) {
				group.Grants = append(group.Grants, access.CapabilityGrant{Capability: capability, ClusterPatterns: append([]string(nil), binding.ClusterPatterns...), ResourcePatterns: append([]string(nil), binding.ResourcePatterns...)})
			}
		}
	}
	return group, nil
}

func (s Server) effectiveGroup(ctx context.Context, principal accessPrincipal) (access.Group, error) {
	if principal.Source == "local-root" && principal.ID == "root" {
		group, _ := access.BuiltinGroup(access.GroupRoot)
		return group, nil
	}
	fallback, _ := access.BuiltinGroup(access.GroupAdmin)
	if s.access == nil {
		return fallback, nil
	}
	if identity.IsOIDCPrincipalSource(principal.Source) {
		stored, err := s.access.GetIdentityPrincipal(ctx, principal.Source, principal.ID)
		if err == nil && !stored.SuspendedAt.IsZero() {
			return defaultDenyGroup(principal), nil
		}
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return access.Group{}, err
		}
	}
	assignments, err := s.access.ListUserGroupAssignmentsForPrincipal(ctx, principal.Source, principal.ID)
	if err != nil {
		return access.Group{}, err
	}
	if len(assignments) == 0 {
		if identity.IsOIDCPrincipalSource(principal.Source) {
			return defaultDenyGroup(principal), nil
		}
		return fallback, nil
	}
	combined := access.Group{ID: access.GroupID("effective:" + principal.Source + ":" + principal.ID), Name: "Effective access", Kind: access.GroupKindCustom, ReadOnly: true}
	for _, assignment := range assignments {
		group, found, groupErr := s.accessGroup(ctx, assignment.GroupID)
		if groupErr != nil {
			return access.Group{}, groupErr
		}
		if !found {
			continue
		}
		combined.Grants = append(combined.Grants, group.Grants...)
	}
	return combined, nil
}

func defaultDenyGroup(principal accessPrincipal) access.Group {
	return access.Group{
		ID:          access.GroupID("effective:" + principal.Source + ":" + principal.ID),
		Name:        "No roles assigned",
		Description: "Authenticated identity without an applicable Role Set",
		Kind:        access.GroupKindCustom,
		ReadOnly:    true,
	}
}

func (s Server) requireAccessStore(w http.ResponseWriter) bool {
	if s.access != nil {
		return true
	}
	writeAPIError(w, http.StatusServiceUnavailable, "storage_unavailable", "access storage is not configured")
	return false
}

func (s Server) requireUserAdmin(w http.ResponseWriter, r *http.Request) bool {
	principal := s.currentPrincipal(r)
	capability := userAdminCapabilityForRequest(r)
	request := access.EvaluationRequest{Capability: capability}
	decision, err := s.evaluatePrincipalAccess(r.Context(), principal, request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return false
	}
	if decision.Allowed {
		return true
	}
	message := decision.Reason
	if message == "" {
		message = "group management capability is required"
	}
	if err := s.recordAuthorizationDeniedAudit(r, request, message); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record authorization decision failed")
		return false
	}
	writeAPIError(w, http.StatusForbidden, "forbidden", message)
	return false
}

func validateAccessGroupRequest(group storage.AccessGroup) error {
	return nil
}

func (s Server) recordAccessAudit(r *http.Request, operation, targetType, targetName string, request any, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	event := s.accessAuditEvent(r, operation, targetType, targetName, request, success, errorMessage)
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func (s Server) accessAuditEvent(r *http.Request, operation, targetType, targetName string, request any, success bool, errorMessage string) storage.AuditEvent {
	body := ""
	if request != nil {
		if encoded, err := json.Marshal(request); err == nil {
			body = string(encoded)
		}
	}
	principal := s.currentPrincipal(r)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, principal, userAdminCapabilityForRequest(r), access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = targetType
	event.TargetName = targetName
	event.RequestJSON = body
	event.Success = success
	event.ErrorMessage = errorMessage
	return event
}

func userAdminCapabilityForRequest(r *http.Request) access.Capability {
	if strings.HasSuffix(r.URL.Path, "/access/simulate") || strings.Contains(r.URL.Path, "/access/diff/") {
		return access.CapabilityUserAdminRead
	}
	if strings.HasSuffix(r.URL.Path, "/archive") || strings.HasSuffix(r.URL.Path, "/restore") || strings.HasSuffix(r.URL.Path, "/suspend") || strings.HasSuffix(r.URL.Path, "/activate") || strings.HasSuffix(r.URL.Path, "/revoke-sessions") {
		return access.CapabilityUserAdminUpdate
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return access.CapabilityUserAdminRead
	case http.MethodPost:
		return access.CapabilityUserAdminCreate
	case http.MethodDelete:
		return access.CapabilityUserAdminDelete
	default:
		return access.CapabilityUserAdminUpdate
	}
}
