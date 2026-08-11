package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) certificateAuditEvent(r *http.Request, operation, id, kind string, success bool, errorMessage string) storage.AuditEvent {
	body, _ := json.Marshal(struct {
		ID   string `json:"id"`
		Kind string `json:"kind,omitempty"`
	}{ID: id, Kind: kind})
	event := s.newAuditEvent(r, s.currentPrincipal(r), secretMutationCapability(operation), access.Target{})
	event.Operation = operation
	event.TargetType = "certificate_material"
	event.TargetName = id
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	return event
}

func secretMutationCapability(operation string) access.Capability {
	switch {
	case strings.HasSuffix(operation, ".add"):
		return access.CapabilitySecretCreate
	case strings.HasSuffix(operation, ".replace"):
		return access.CapabilitySecretUpdate
	default:
		return access.CapabilitySecretDelete
	}
}

func (s Server) recordCertificateAudit(r *http.Request, operation, id, kind string, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	_, err := s.audit.RecordAuditEvent(r.Context(), s.certificateAuditEvent(r, operation, id, kind, success, errorMessage))
	return err
}
