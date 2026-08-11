package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type clusterAuditDetails struct {
	ID       string `json:"id,omitempty"`
	Name     string `json:"name,omitempty"`
	ReadOnly *bool  `json:"readonly,omitempty"`
	Enabled  *bool  `json:"enabled,omitempty"`
	Count    int    `json:"count,omitempty"`
}

func (s Server) requireClusterCapability(w http.ResponseWriter, r *http.Request, clusterID string, capability access.Capability) bool {
	principal := s.currentPrincipal(r)
	request := access.EvaluationRequest{
		Capability: capability,
		Target:     access.Target{ClusterID: clusterID},
	}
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
		message = "cluster management capability is required"
	}
	if err := s.recordAuthorizationDeniedAudit(r, request, message); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record authorization decision failed")
		return false
	}
	writeAPIError(w, http.StatusForbidden, "forbidden", message)
	return false
}

func clusterAuditRequest(request ClusterRequest) clusterAuditDetails {
	return clusterAuditDetails{
		ID:       request.ID,
		Name:     request.Name,
		ReadOnly: request.ReadOnly,
		Enabled:  request.Enabled,
	}
}

func (s Server) recordClusterAudit(r *http.Request, operation, clusterID, clusterName string, details clusterAuditDetails, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	event := s.clusterAuditEvent(r, operation, clusterID, clusterName, details, success, errorMessage)
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func (s Server) clusterAuditEvent(r *http.Request, operation, clusterID, clusterName string, details clusterAuditDetails, success bool, errorMessage string) storage.AuditEvent {
	body, _ := json.Marshal(details)
	principal := s.currentPrincipal(r)
	event := s.newAuditEvent(r, principal, clusterAuditCapability(operation), access.Target{ClusterID: clusterID})
	event.ClusterID = clusterID
	event.ClusterName = clusterName
	event.Operation = operation
	event.TargetType = "cluster"
	event.TargetName = clusterID
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	return event
}

func clusterAuditCapability(operation string) access.Capability {
	switch operation {
	case "cluster.create":
		return access.CapabilityClusterCreate
	case "cluster.delete":
		return access.CapabilityClusterDelete
	case "cluster.export":
		return access.CapabilityClusterReadConfig
	case "cluster.import":
		return access.CapabilityClusterImport
	case "cluster.select":
		return access.CapabilityClusterView
	default:
		return access.CapabilityClusterUpdate
	}
}
