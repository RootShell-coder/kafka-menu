package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
)

func (s Server) recordSchemaMutation(w http.ResponseWriter, r *http.Request, capability access.Capability, operation, subject string, details any, apply func() error) bool {
	if err := s.recordSchemaAudit(r, capability, operation+".intent", subject, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record Schema Registry operation intent failed")
		return false
	}
	err := apply()
	errorMessage := ""
	if err != nil {
		errorMessage = sanitizedOperationError(err)
	}
	if auditErr := s.recordSchemaAudit(r, capability, operation+".result", subject, details, err == nil, errorMessage); auditErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "Schema Registry operation completed but result audit failed")
		return false
	}
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "schema_registry_operation_failed", errorMessage)
		return false
	}
	return true
}

func (s Server) recordSchemaAudit(r *http.Request, capability access.Capability, operation, subject string, details any, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID, SchemaSubject: subject})
	event.ClusterID, event.ClusterName, event.Operation = cluster.ID, cluster.Name, operation
	event.TargetType, event.TargetName, event.RequestJSON = "schema_subject", subject, string(body)
	event.Success, event.ErrorMessage = success, errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
