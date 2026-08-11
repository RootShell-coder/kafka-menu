package httpapi

import (
	"context"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
)

type principalContextKey struct{}

func (s Server) sessionHandler(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal, authenticated := s.resolvePrincipal(r)
		if !authenticated && s.authenticationRequired() && !isPublicSessionPath(r.URL.Path) {
			writeAPIError(w, http.StatusUnauthorized, "authentication_required", "login is required")
			return
		}
		if !authenticated {
			principal = accessPrincipal{Source: "local", ID: "local-admin"}
		}
		r = requestWithPrincipal(r, principal)
		if authenticated && identity.IsOIDCPrincipalSource(principal.Source) && !isPublicSessionPath(r.URL.Path) {
			assigned, err := s.oidcPrincipalAssigned(r.Context(), principal)
			if err != nil {
				writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
				return
			}
			if !assigned {
				if err := s.recordSessionAudit(requestWithPrincipal(r, principal), "authorization.assignment_required", principal.Source+":"+principal.ID, principal, false, "Kafka Menu group assignment is required"); err != nil {
					writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record assignment decision failed")
					return
				}
				writeAPIError(w, http.StatusForbidden, "assignment_required", "Kafka Menu group assignment is required")
				return
			}
		}
		if !isPublicSessionPath(r.URL.Path) {
			var ok bool
			r, ok = s.requestWithSessionCluster(w, r)
			if !ok {
				return
			}
		}
		if !isPublicSessionPath(r.URL.Path) && !s.requireRouteAccess(w, r) {
			return
		}
		next(w, r)
	}
}

func requestWithPrincipal(r *http.Request, principal accessPrincipal) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), principalContextKey{}, principal))
}

func (s Server) authenticationRequired() bool {
	return s.requireAuthentication || (s.rootSessions != nil && s.rootSessions.Available()) || (s.oidcSessions != nil && s.oidcSessions.Available())
}

func (s Server) resolvePrincipal(r *http.Request) (accessPrincipal, bool) {
	if session, ok := s.rootSession(r); ok {
		return accessPrincipal{Source: session.Principal.Source, ID: session.Principal.ID, Username: "root", SessionID: session.AuditID}, true
	}
	if session, ok := s.oidcSession(r); ok {
		return accessPrincipal{
			Source:    session.Principal.Source,
			ID:        session.Principal.ID,
			Username:  session.PreferredUsername,
			Email:     session.Email,
			SessionID: session.AuditID,
		}, true
	}
	return accessPrincipal{}, false
}

func principalFromContext(ctx context.Context) (accessPrincipal, bool) {
	principal, ok := ctx.Value(principalContextKey{}).(accessPrincipal)
	return principal, ok && principal.Source != "" && principal.ID != ""
}

func isPublicSessionPath(path string) bool {
	return path == "/api/v1/root/session" || path == "/api/v1/oidc/session"
}

func (s Server) oidcPrincipalAssigned(ctx context.Context, principal accessPrincipal) (bool, error) {
	if s.access == nil {
		return false, nil
	}
	assignments, err := s.access.ListUserGroupAssignmentsForPrincipal(ctx, principal.Source, principal.ID)
	if err != nil {
		return false, err
	}
	for _, assignment := range assignments {
		if assignment.GroupID == string(access.GroupRoot) {
			continue
		}
		if _, found, groupErr := s.accessGroup(ctx, assignment.GroupID); groupErr != nil {
			return false, groupErr
		} else if found {
			return true, nil
		}
	}
	return false, nil
}
