package httpapi

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleOIDCLogin(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	if s.oidcSessions == nil || !s.oidcSessions.Available() {
		http.Error(w, "OIDC login is not configured", http.StatusServiceUnavailable)
		return
	}
	if !allowLoginAttempt(w, r, s.oidcLoginByIP, s.oidcLoginGlobal) {
		return
	}
	loginURL, signedState, err := s.oidcSessions.BeginLogin()
	if err != nil {
		http.Error(w, "OIDC login could not be started", http.StatusServiceUnavailable)
		return
	}
	http.SetCookie(w, oidcFlowCookie(r, signedState, 300))
	http.Redirect(w, r, loginURL, http.StatusFound)
}

func (s Server) handleOIDCCallback(w http.ResponseWriter, r *http.Request) {
	anonymous := accessPrincipal{Source: "anonymous", ID: "oidc"}
	if !allowReadMethod(w, r) {
		return
	}
	if s.oidcSessions == nil || !s.oidcSessions.Available() {
		http.Error(w, "OIDC login is not configured", http.StatusServiceUnavailable)
		return
	}
	if strings.TrimSpace(r.URL.Query().Get("error")) != "" {
		if err := s.recordSessionAudit(r, "identity.oidc.login", "oidc", anonymous, false, "OIDC provider rejected login"); err != nil {
			http.Error(w, "record OIDC login failure failed", http.StatusInternalServerError)
			return
		}
		http.Error(w, "OIDC provider rejected login", http.StatusUnauthorized)
		return
	}
	flowCookie, cookieErr := r.Cookie(oidcFlowCookieName)
	http.SetCookie(w, oidcFlowCookie(r, "", -1))
	if cookieErr != nil {
		if err := s.recordSessionAudit(r, "identity.oidc.login", "oidc", anonymous, false, "OIDC login validation failed"); err != nil {
			http.Error(w, "record OIDC login failure failed", http.StatusInternalServerError)
			return
		}
		http.Error(w, "OIDC login validation failed", http.StatusUnauthorized)
		return
	}
	session, signedID, err := s.oidcSessions.CompleteLogin(r.Context(), strings.TrimSpace(r.URL.Query().Get("state")), strings.TrimSpace(r.URL.Query().Get("code")), flowCookie.Value)
	if err != nil {
		if auditErr := s.recordSessionAudit(r, "identity.oidc.login", "oidc", anonymous, false, "OIDC login validation failed"); auditErr != nil {
			http.Error(w, "record OIDC login failure failed", http.StatusInternalServerError)
			return
		}
		http.Error(w, "OIDC login validation failed", http.StatusUnauthorized)
		return
	}
	if s.access == nil {
		_ = s.oidcSessions.Logout(signedID)
		if auditErr := s.recordSessionAudit(r, "identity.oidc.login", "oidc", anonymous, false, "identity storage is unavailable"); auditErr != nil {
			http.Error(w, "record OIDC login failure failed", http.StatusInternalServerError)
			return
		}
		http.Error(w, "identity storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	if err := s.access.UpsertIdentityPrincipal(r.Context(), storage.IdentityPrincipal{
		Source:   session.Principal.Source,
		ID:       session.Principal.ID,
		Username: session.PreferredUsername,
		Email:    session.Email,
	}); err != nil {
		_ = s.oidcSessions.Logout(signedID)
		if auditErr := s.recordSessionAudit(r, "identity.oidc.login", "oidc", anonymous, false, "identity registration failed"); auditErr != nil {
			http.Error(w, "record OIDC login failure failed", http.StatusInternalServerError)
			return
		}
		if errors.Is(err, storage.ErrIdentityEmailConflict) {
			http.Error(w, "verified email is already registered to another identity", http.StatusConflict)
			return
		}
		http.Error(w, "identity registration failed", http.StatusInternalServerError)
		return
	}
	principal := accessPrincipal{
		Source:    session.Principal.Source,
		ID:        session.Principal.ID,
		Username:  session.PreferredUsername,
		Email:     session.Email,
		SessionID: session.AuditID,
	}
	if auditErr := s.recordSessionAudit(r, "identity.oidc.login", principal.Source+":"+principal.ID, principal, true, ""); auditErr != nil {
		_ = s.oidcSessions.Logout(signedID)
		http.Error(w, "record OIDC login failed", http.StatusInternalServerError)
		return
	}
	http.SetCookie(w, oidcSessionCookie(r, signedID, session.ExpiresAt, 0))
	http.Redirect(w, r, "/", http.StatusFound)
}

const oidcFlowCookieName = "kafkamenu_oidc_flow"

func oidcFlowCookie(r *http.Request, value string, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:     oidcFlowCookieName,
		Value:    value,
		Path:     "/auth/oidc/callback",
		MaxAge:   maxAge,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   isSecureRequest(r),
	}
}

func (s Server) handleOIDCSession(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.writeOIDCSessionStatus(w, r, "")
	case http.MethodDelete:
		logoutURL := ""
		principal := accessPrincipal{}
		authenticated := false
		if session, ok := s.oidcSession(r); ok {
			principal = accessPrincipal{
				Source: session.Principal.Source, ID: session.Principal.ID,
				Username: session.PreferredUsername, Email: session.Email, SessionID: session.AuditID,
			}
			authenticated = true
		}
		if s.oidcSessions != nil {
			logoutURL = s.oidcSessions.ProviderLogoutURL()
			if cookie, err := r.Cookie(identity.OIDCSessionCookieName); err == nil {
				_ = s.oidcSessions.Logout(cookie.Value)
			}
		}
		http.SetCookie(w, oidcSessionCookie(r, "", time.Now().Add(-time.Hour), -1))
		if authenticated {
			s.watchers.CancelSessionWithReason(clusterSelectionSessionID(principal), WatchInvalidationSessionEnded)
			if s.sessionClusters != nil && principal.SessionID != "" {
				if err := s.sessionClusters.ClearSessionCluster(r.Context(), clusterSelectionSessionID(principal)); err != nil {
					writeAPIError(w, http.StatusInternalServerError, "session_cluster_cleanup_failed", "clear OIDC cluster selection failed")
					return
				}
			}
			if err := s.recordSessionAudit(r, "identity.oidc.logout", principal.Source+":"+principal.ID, principal, true, ""); err != nil {
				writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record OIDC logout failed")
				return
			}
		}
		s.writeOIDCSessionStatus(w, r, logoutURL)
	default:
		w.Header().Set("Allow", "GET, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) writeOIDCSessionStatus(w http.ResponseWriter, r *http.Request, logoutURL string) {
	response := OIDCSessionResponse{
		ServerTime: time.Now().UTC(),
		Available:  s.oidcSessions != nil && s.oidcSessions.Available(),
		LoginURL:   "/auth/oidc/login",
		LogoutURL:  logoutURL,
	}
	if session, ok := s.oidcSession(r); ok {
		principal := accessPrincipal{Source: session.Principal.Source, ID: session.Principal.ID}
		response.Authenticated = true
		response.Principal = PrincipalRow{Source: principal.Source, ID: principal.ID}
		response.Username = session.PreferredUsername
		response.ExpiresAt = session.ExpiresAt
		if assigned, _ := s.oidcPrincipalAssigned(r.Context(), principal); assigned {
			response.Assigned = true
			if group, err := s.effectiveGroup(r.Context(), principal); err == nil {
				response.Group = groupRow(group)
			}
		}
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) oidcSession(r *http.Request) (identity.OIDCSession, bool) {
	if s.oidcSessions == nil {
		return identity.OIDCSession{}, false
	}
	cookie, err := r.Cookie(identity.OIDCSessionCookieName)
	if err != nil {
		return identity.OIDCSession{}, false
	}
	return s.oidcSessions.Session(cookie.Value)
}

func oidcSessionCookie(r *http.Request, value string, expires time.Time, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:     identity.OIDCSessionCookieName,
		Value:    value,
		Path:     "/",
		Expires:  expires,
		MaxAge:   maxAge,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   isSecureRequest(r),
	}
}
