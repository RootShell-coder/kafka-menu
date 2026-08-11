package httpapi

import (
	"errors"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleIdentityPrincipalAction(w http.ResponseWriter, r *http.Request, source, principalID, action string) {
	if action == "revoke-sessions" {
		s.revokeIdentityPrincipalSessions(w, r, source, principalID)
		return
	}
	if action != "suspend" && action != "activate" {
		writeAPIError(w, http.StatusNotFound, "not_found", "identity principal action was not found")
		return
	}
	current := s.currentPrincipal(r)
	if current.Source == source && current.ID == principalID && action == "suspend" {
		writeAPIError(w, http.StatusConflict, "current_principal", "the current signed-in user cannot suspend itself")
		return
	}
	mutations, ok := s.access.(auditedIdentityPrincipalStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited identity storage is unavailable")
		return
	}
	suspended := action == "suspend"
	event := s.accessAuditEvent(r, "identity.principal."+action, "principal", source+"/"+principalID, map[string]any{"principal_source": source, "principal_id": principalID, "suspended": suspended}, true, "")
	if err := mutations.SetIdentityPrincipalSuspendedWithAudit(r.Context(), source, principalID, suspended, event); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "identity principal was not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "update identity principal state failed")
		return
	}
	if suspended {
		s.revokePrincipalRuntime(source, principalID)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) revokeIdentityPrincipalSessions(w http.ResponseWriter, r *http.Request, source, principalID string) {
	if s.oidcSessions == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "oidc_sessions_unavailable", "OIDC session storage is unavailable")
		return
	}
	revoked := s.oidcSessions.RevokePrincipalSessions(identity.Principal{Source: source, ID: principalID})
	s.watchers.CancelPrincipal(source, principalID)
	if err := s.recordAccessAudit(r, "identity.principal.sessions.revoke", "principal", source+"/"+principalID, map[string]any{"revoked_sessions": revoked}, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record session revocation failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"revoked_sessions": revoked})
}

func (s Server) revokePrincipalRuntime(source, principalID string) {
	if s.oidcSessions != nil {
		s.oidcSessions.RevokePrincipalSessions(identity.Principal{Source: source, ID: principalID})
	}
	s.watchers.CancelPrincipal(source, principalID)
}
