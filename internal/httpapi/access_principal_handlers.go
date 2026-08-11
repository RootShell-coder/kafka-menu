package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type auditedIdentityPrincipalStore interface {
	DeleteIdentityPrincipalWithAudit(context.Context, string, string, storage.AuditEvent) error
	SetIdentityPrincipalSuspendedWithAudit(context.Context, string, string, bool, storage.AuditEvent) error
}

func (s Server) handleAccessPrincipalPath(w http.ResponseWriter, r *http.Request) {
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	parts, ok := splitEscapedPath(w, strings.TrimPrefix(r.URL.Path, "/api/v1/access/principals/"))
	if !ok {
		writeAPIError(w, http.StatusNotFound, "not_found", "identity principal path not found")
		return
	}
	if len(parts) == 3 && r.Method == http.MethodPost {
		s.handleIdentityPrincipalAction(w, r, parts[0], parts[1], parts[2])
		return
	}
	if len(parts) != 2 || r.Method != http.MethodDelete {
		w.Header().Set("Allow", "DELETE, POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	s.handleDeleteIdentityPrincipal(w, r, parts[0], parts[1])
}

func (s Server) handleDeleteIdentityPrincipal(w http.ResponseWriter, r *http.Request, source, principalID string) {
	current := s.currentPrincipal(r)
	if current.Source == source && current.ID == principalID {
		writeAPIError(w, http.StatusConflict, "current_principal", "the current signed-in user cannot delete itself")
		return
	}
	stored, err := s.access.GetIdentityPrincipal(r.Context(), source, principalID)
	if errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusNotFound, "not_found", "identity principal was not found")
		return
	}
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load identity principal failed")
		return
	}
	var request struct {
		Confirmation string `json:"confirmation"`
	}
	if !readJSON(w, r, &request) {
		return
	}
	required := stored.Email
	if required == "" {
		required = source + "/" + principalID
	}
	if request.Confirmation != required {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match the user email")
		return
	}
	mutations, ok := s.access.(auditedIdentityPrincipalStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited identity storage is unavailable")
		return
	}
	event := s.accessAuditEvent(r, "identity.principal.delete", "principal", source+"/"+principalID, map[string]string{"principal_source": source, "principal_id": principalID}, true, "")
	if err := mutations.DeleteIdentityPrincipalWithAudit(r.Context(), source, principalID, event); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "identity principal was not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "delete identity principal failed")
		return
	}
	s.watchers.CancelPrincipal(source, principalID)
	if s.oidcSessions != nil {
		s.oidcSessions.RevokePrincipalSessions(identity.Principal{Source: source, ID: principalID})
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) handleAccessPrincipals(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	if !s.requireAccessStore(w) || !s.requireUserAdmin(w, r) {
		return
	}
	query, ok := parseListQuery(w, r, map[string]struct{}{"email": {}, "username": {}, "source": {}, "last_seen": {}, "groups": {}, "status": {}}, fieldSet("id", "source", "username", "email", "created_at", "last_seen_at", "suspended_at", "group_ids"), "email")
	if !ok {
		return
	}
	ctx, cancel := query.context(r.Context())
	defer cancel()
	filter := parsePrincipalFilter(query.Filter)
	principals, err := s.access.ListIdentityPrincipals(ctx)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list identity principals failed")
		return
	}
	assignments, err := s.access.ListUserGroupAssignments(ctx)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list identity group assignments failed")
		return
	}
	groupsByPrincipal := make(map[string][]string)
	for _, assignment := range assignments {
		key := assignment.PrincipalSource + "\x00" + assignment.PrincipalID
		groupsByPrincipal[key] = append(groupsByPrincipal[key], assignment.GroupID)
	}
	groupSearchTerms, err := s.accessGroupSearchTerms(ctx, filter.Text+" "+filter.RoleSet)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load access profile search data failed")
		return
	}
	clusterMembers := map[string]struct{}{}
	if filter.ClusterID != "" {
		clusterAssignments, clusterErr := s.access.ListClusterUserAssignments(ctx, filter.ClusterID)
		if clusterErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "storage_error", "load cluster access filter failed")
			return
		}
		for _, assignment := range clusterAssignments {
			clusterMembers[assignment.PrincipalSource+"\x00"+assignment.PrincipalID] = struct{}{}
		}
	}
	rows := make([]IdentityPrincipalRow, 0, len(principals))
	for _, principal := range principals {
		row := IdentityPrincipalRow{
			Source:      principal.Source,
			ID:          principal.ID,
			Username:    principal.Username,
			Email:       principal.Email,
			CreatedAt:   principal.CreatedAt,
			LastSeenAt:  principal.LastSeenAt,
			SuspendedAt: principal.SuspendedAt,
			GroupIDs:    groupsByPrincipal[principal.Source+"\x00"+principal.ID],
		}
		if s.oidcSessions != nil {
			row.ActiveSessions = s.oidcSessions.ActiveSessions(identity.Principal{Source: principal.Source, ID: principal.ID})
		}
		if principalMatchesFilter(row, filter, groupSearchTerms, clusterMembers, time.Now().UTC()) {
			rows = append(rows, row)
		}
	}
	page, total, next := pagePrincipalRows(rows, query)
	writeListJSON(w, http.StatusOK, IdentityPrincipalListResponse{ServerTime: time.Now().UTC(), Principals: page, Total: total, NextPageToken: next}, "principals", query)
}

func (s Server) accessGroupSearchTerms(ctx context.Context, filter string) (map[string]string, error) {
	terms := make(map[string]string)
	if filter == "" {
		return terms, nil
	}
	groups, ok := s.accessGroups(ctx)
	if !ok {
		return nil, fmt.Errorf("list access profiles")
	}
	roleNames := make(map[string]string)
	if repository, ok := s.access.(accessRoleStore); ok {
		roles, err := repository.ListAccessRoles(ctx)
		if err != nil {
			return nil, err
		}
		for _, role := range roles {
			roleNames[role.ID] = role.Name + " " + role.Description
		}
	}
	for _, group := range groups {
		values := []string{string(group.ID), group.Name, group.Description}
		for _, binding := range group.RoleBindings {
			values = append(values, binding.RoleID, roleNames[binding.RoleID])
		}
		terms[string(group.ID)] = strings.ToLower(strings.Join(values, " "))
	}
	return terms, nil
}

func principalSortValue(row IdentityPrincipalRow, field string) string {
	switch field {
	case "email":
		return strings.ToLower(row.Email)
	case "source":
		return strings.ToLower(row.Source)
	case "last_seen":
		return row.LastSeenAt.UTC().Format(time.RFC3339Nano)
	case "groups":
		return strings.ToLower(strings.Join(row.GroupIDs, "\x00"))
	case "status":
		if row.SuspendedAt.IsZero() {
			return "active"
		}
		return "suspended"
	default:
		if row.Email != "" {
			return strings.ToLower(row.Email)
		}
		if row.Username != "" {
			return strings.ToLower(row.Username)
		}
		return strings.ToLower(row.ID)
	}
}
