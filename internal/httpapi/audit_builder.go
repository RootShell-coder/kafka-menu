package httpapi

import (
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	auditcore "github.com/RootShell-coder/kafka-menu/internal/audit"
	"github.com/RootShell-coder/kafka-menu/internal/platform"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) newAuditEvent(r *http.Request, principal accessPrincipal, capability access.Capability, target access.Target) storage.AuditEvent {
	cluster := s.activeCluster(r.Context()).Kafka
	metadata := platform.RequestMetadataFromContext(r.Context())
	remoteAddress := metadata.ClientIP
	if remoteAddress == "" {
		remoteAddress = directRemoteAddress(r.RemoteAddr)
	}
	accessDecision := auditcore.AccessDecision{Capability: string(capability)}

	if principal.Source == "anonymous" {
		return auditcore.NewEvent(auditcore.EventOptions{
			Timestamp: time.Now().UTC(),
			Identity:  auditIdentity(principal),
			Request:   auditcore.RequestContext{RequestID: metadata.RequestID, RemoteAddress: remoteAddress},
			Access:    accessDecision,
		})
	}
	group, err := s.effectiveGroup(r.Context(), principal)
	if err != nil {
		if capability != "" {
			accessDecision.Code = "effective_access_failed"
			accessDecision.Reason = "effective access is unavailable"
		}
		return auditcore.NewEvent(auditcore.EventOptions{
			Timestamp: time.Now().UTC(), Identity: auditIdentity(principal),
			Request: auditcore.RequestContext{RequestID: metadata.RequestID, RemoteAddress: remoteAddress}, Access: accessDecision,
		})
	}
	accessDecision.GroupID = string(group.ID)
	if capability != "" {
		decision := access.NewEffectiveAccess(group).Evaluate(access.EvaluationRequest{
			Capability: capability,
			Target:     target,
			ClusterPolicy: access.ClusterPolicy{
				ReadOnly:        cluster.ReadOnly,
				CredentialsMode: access.CredentialsModeReadWrite,
			},
		})
		accessDecision.Code = decision.Code
		accessDecision.Reason = decision.Reason
		if decision.Allowed {
			accessDecision.Code = "allowed"
			accessDecision.Reason = "capability granted"
		}
	}
	return auditcore.NewEvent(auditcore.EventOptions{
		Timestamp: time.Now().UTC(), Identity: auditIdentity(principal),
		Request: auditcore.RequestContext{RequestID: metadata.RequestID, RemoteAddress: remoteAddress}, Access: accessDecision,
	})
}

func auditIdentity(principal accessPrincipal) auditcore.Identity {
	return auditcore.Identity{
		Source: principal.Source, ID: principal.ID, Username: principal.Username,
		Email: principal.Email, SessionID: principal.SessionID,
	}
}

func directRemoteAddress(remoteAddr string) string {
	remoteAddr = strings.TrimSpace(remoteAddr)
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		return host
	}
	return remoteAddr
}

func (s Server) recordAuthorizationDeniedAudit(r *http.Request, request access.EvaluationRequest, message string) error {
	if s.audit == nil {
		return nil
	}
	event := s.newAuditEvent(r, s.currentPrincipal(r), request.Capability, request.Target)
	event.ClusterID = request.Target.ClusterID
	event.ClusterName = s.activeCluster(r.Context()).Kafka.Name
	event.Operation = "authorization.denied"
	event.TargetType = "http_route"
	event.TargetName = r.URL.Path
	event.Success = false
	event.ErrorMessage = message
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func (s Server) recordSessionAudit(r *http.Request, operation, targetName string, principal accessPrincipal, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	event := s.newAuditEvent(r, principal, "", access.Target{})
	cluster := s.activeCluster(r.Context()).Kafka
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "identity"
	event.TargetName = targetName
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
