package httpapi

import (
	"errors"
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/identity"
	"github.com/RootShell-coder/kafka-menu/internal/platform"
)

func (s Server) handleRootSession(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.handleRootSessionStatus(w, r)
	case http.MethodPost:
		s.handleRootSessionLogin(w, r)
	case http.MethodPut:
		s.handleRootPasswordRotation(w, r)
	case http.MethodDelete:
		s.handleRootSessionLogout(w, r)
	default:
		w.Header().Set("Allow", "GET, POST, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleRootPasswordRotation(w http.ResponseWriter, r *http.Request) {
	principal, authenticated := s.resolvePrincipal(r)
	if !authenticated || principal.Source != "local-root" || principal.ID != "root" {
		writeAPIError(w, http.StatusForbidden, "root_required", "an authenticated local root session is required")
		return
	}
	if s.rootSessions == nil || !s.rootSessions.RotationAvailable() {
		writeAPIError(w, http.StatusConflict, "rotation_unavailable", "root password rotation requires controlled verifier-file storage")
		return
	}
	var request RootPasswordRotationRequest
	if !readJSON(w, r, &request) {
		return
	}
	if len(request.NewPassword) < 12 {
		_ = s.recordRootSessionAuditForPrincipal(r, "identity.root.password.rotate", principal, false, "new root password does not meet policy")
		writeAPIError(w, http.StatusBadRequest, "weak_password", "new root password must contain at least 12 characters")
		return
	}
	rotated, err := s.rootSessions.RotatePassword(request.CurrentPassword, request.NewPassword)
	if err != nil {
		_ = s.recordRootSessionAuditForPrincipal(r, "identity.root.password.rotate", principal, false, "root password rotation failed")
		writeAPIError(w, http.StatusInternalServerError, "rotation_failed", "root password rotation failed")
		return
	}
	if !rotated {
		_ = s.recordRootSessionAuditForPrincipal(r, "identity.root.password.rotate", principal, false, "invalid current root credentials")
		writeAPIError(w, http.StatusUnauthorized, "invalid_credentials", "invalid current root credentials")
		return
	}
	if err := s.recordRootSessionAuditForPrincipal(r, "identity.root.password.rotate", principal, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root password rotation failed")
		return
	}
	s.watchers.CancelSessionWithReason(clusterSelectionSessionID(principal), WatchInvalidationSessionEnded)
	http.SetCookie(w, rootSessionCookie(r, "", time.Now().Add(-time.Hour), -1))
	writeJSON(w, http.StatusOK, RootSessionResponse{ServerTime: time.Now().UTC(), Available: true, RotationAvailable: true})
}

func (s Server) handleRootSessionStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.rootSessionResponse(r))
}

func (s Server) handleRootSessionLogin(w http.ResponseWriter, r *http.Request) {
	if !allowLoginAttempt(w, r, s.rootLoginByIP, s.rootLoginGlobal) {
		return
	}
	var request RootSessionRequest
	if !readJSON(w, r, &request) {
		return
	}
	if s.rootSessions == nil || !s.rootSessions.Available() {
		if err := s.recordRootSessionAudit(r, "identity.root.login", false, "local root login is not configured"); err != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root login failure failed")
			return
		}
		writeAPIError(w, http.StatusServiceUnavailable, "root_unavailable", "local root login is not configured")
		return
	}
	session, signedID, ok, err := s.rootSessions.Login(request.Password)
	if errors.Is(err, identity.ErrRootPasswordUnavailable) {
		if auditErr := s.recordRootSessionAudit(r, "identity.root.login", false, "local root login is not configured"); auditErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root login failure failed")
			return
		}
		writeAPIError(w, http.StatusServiceUnavailable, "root_unavailable", "local root login is not configured")
		return
	}
	if err != nil {
		if auditErr := s.recordRootSessionAudit(r, "identity.root.login", false, "local root login failed"); auditErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root login failure failed")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "root_session_failed", "local root login failed")
		return
	}
	if !ok {
		if auditErr := s.recordRootSessionAudit(r, "identity.root.login", false, "invalid root credentials"); auditErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root login failure failed")
			return
		}
		writeAPIError(w, http.StatusUnauthorized, "invalid_credentials", "invalid root credentials")
		return
	}
	if auditErr := s.recordRootSessionAuditForPrincipal(r, "identity.root.login", accessPrincipal{Source: session.Principal.Source, ID: session.Principal.ID, Username: "root", SessionID: session.AuditID}, true, ""); auditErr != nil {
		_ = s.rootSessions.Logout(signedID)
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root login failed")
		return
	}
	http.SetCookie(w, rootSessionCookie(r, signedID, session.ExpiresAt, 0))
	s.rootLoginByIP.Reset(loginRateKey(r))
	writeJSON(w, http.StatusOK, rootSessionResponseFromSession(s.rootSessions.Available(), s.rootSessions.RotationAvailable(), session))
}

func (s Server) handleRootSessionLogout(w http.ResponseWriter, r *http.Request) {
	cookie, err := r.Cookie(identity.RootSessionCookieName)
	existed := false
	principal := s.currentPrincipal(r)
	if err == nil && s.rootSessions != nil {
		existed = s.rootSessions.Logout(cookie.Value)
	}
	http.SetCookie(w, rootSessionCookie(r, "", time.Now().Add(-time.Hour), -1))
	if existed {
		s.watchers.CancelSessionWithReason(clusterSelectionSessionID(principal), WatchInvalidationSessionEnded)
		if s.sessionClusters != nil && principal.SessionID != "" {
			if err := s.sessionClusters.ClearSessionCluster(r.Context(), clusterSelectionSessionID(principal)); err != nil {
				writeAPIError(w, http.StatusInternalServerError, "session_cluster_cleanup_failed", "clear root cluster selection failed")
				return
			}
		}
		if err := s.recordRootSessionAuditForPrincipal(r, "identity.root.logout", principal, true, ""); err != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record root logout failed")
			return
		}
	}
	writeJSON(w, http.StatusOK, RootSessionResponse{ServerTime: time.Now().UTC(), Available: s.rootSessions != nil && s.rootSessions.Available()})
}

func (s Server) rootSessionResponse(r *http.Request) RootSessionResponse {
	available := s.rootSessions != nil && s.rootSessions.Available()
	if !available {
		return RootSessionResponse{ServerTime: time.Now().UTC(), Available: false}
	}
	if session, ok := s.rootSession(r); ok {
		return rootSessionResponseFromSession(true, s.rootSessions.RotationAvailable(), session)
	}
	return RootSessionResponse{ServerTime: time.Now().UTC(), Available: true, RotationAvailable: s.rootSessions.RotationAvailable()}
}

func rootSessionResponseFromSession(available, rotationAvailable bool, session identity.RootSession) RootSessionResponse {
	group, _ := access.BuiltinGroup(access.GroupRoot)
	return RootSessionResponse{
		ServerTime:        time.Now().UTC(),
		Available:         available,
		Authenticated:     true,
		RotationAvailable: rotationAvailable,
		Principal:         PrincipalRow{ID: session.Principal.ID, Source: session.Principal.Source},
		Group:             groupRow(group),
		ExpiresAt:         session.ExpiresAt,
	}
}

func (s Server) rootSession(r *http.Request) (identity.RootSession, bool) {
	if s.rootSessions == nil {
		return identity.RootSession{}, false
	}
	cookie, err := r.Cookie(identity.RootSessionCookieName)
	if err != nil {
		return identity.RootSession{}, false
	}
	return s.rootSessions.Session(cookie.Value)
}

func rootSessionCookie(r *http.Request, value string, expires time.Time, maxAge int) *http.Cookie {
	return &http.Cookie{
		Name:     identity.RootSessionCookieName,
		Value:    value,
		Path:     "/",
		Expires:  expires.UTC(),
		MaxAge:   maxAge,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   isSecureRequest(r),
	}
}

func isSecureRequest(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	metadata := platform.RequestMetadataFromContext(r.Context())
	return metadata.TrustedProxy && metadata.Scheme == "https"
}

func (s Server) recordRootSessionAudit(r *http.Request, operation string, success bool, errorMessage string) error {
	principal, authenticated := s.resolvePrincipal(r)
	if !authenticated {
		principal = accessPrincipal{Source: "anonymous", ID: "root"}
	}
	return s.recordRootSessionAuditForPrincipal(r, operation, principal, success, errorMessage)
}

func (s Server) recordRootSessionAuditForPrincipal(r *http.Request, operation string, principal accessPrincipal, success bool, errorMessage string) error {
	return s.recordSessionAudit(r, operation, "root", principal, success, errorMessage)
}
