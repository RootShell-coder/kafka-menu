package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) kerberosAuditEvent(r *http.Request, operation, id, kind string, success bool, errorMessage string) storage.AuditEvent {
	body, _ := json.Marshal(struct {
		ID   string `json:"id"`
		Kind string `json:"kind,omitempty"`
	}{ID: id, Kind: kind})
	event := s.newAuditEvent(r, s.currentPrincipal(r), secretMutationCapability(operation), access.Target{})
	event.Operation, event.TargetType, event.TargetName = operation, "kerberos_material", id
	event.RequestJSON, event.Success, event.ErrorMessage = string(body), success, errorMessage
	return event
}

func (s Server) recordKerberosAudit(r *http.Request, operation, id, kind string, success bool, errorMessage string) error {
	if s.audit == nil {
		return nil
	}
	_, err := s.audit.RecordAuditEvent(r.Context(), s.kerberosAuditEvent(r, operation, id, kind, success, errorMessage))
	return err
}
