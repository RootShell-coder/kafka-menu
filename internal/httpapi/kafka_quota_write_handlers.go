package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type quotaAuditDetails struct {
	Entity       []ClientQuotaEntityComponent `json:"entity"`
	ConfigKey    string                       `json:"config_key"`
	Value        float64                      `json:"value,omitempty"`
	Remove       bool                         `json:"remove"`
	ValidateOnly bool                         `json:"validate_only"`
	Status       string                       `json:"status,omitempty"`
}

func (s Server) handleAlterClientQuota(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request AlterClientQuotaRequest
	if !readJSON(w, r, &request) {
		return
	}
	capability := access.CapabilityQuotaUpdate
	if request.Remove {
		capability = access.CapabilityQuotaDelete
	}
	if !s.requireKafkaTargetAccess(w, r, capability, access.Target{}) {
		return
	}
	entity := make([]kafka.ClientQuotaEntityComponent, 0, len(request.Entity))
	for _, component := range request.Entity {
		entity = append(entity, kafka.ClientQuotaEntityComponent{Type: component.Type, Match: component.Match, Name: component.Name})
	}
	coreRequest := kafka.AlterClientQuotaRequest{Entity: entity, ConfigKey: request.ConfigKey, Value: request.Value, Remove: request.Remove, ValidateOnly: request.ValidateOnly}
	details := quotaAuditDetails{Entity: append([]ClientQuotaEntityComponent(nil), request.Entity...), ConfigKey: request.ConfigKey, Value: request.Value, Remove: request.Remove, ValidateOnly: request.ValidateOnly}
	operation := "quota.alter.apply"
	if request.ValidateOnly {
		operation = "quota.alter.preview"
	}
	var key string
	if !request.ValidateOnly {
		if s.reassignmentOperations == nil {
			writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
			return
		}
		var ok bool
		key, ok = idempotencyKey(w, r)
		if !ok {
			return
		}
	}
	if err := s.recordQuotaAudit(r, operation+".intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	var operationID string
	var result kafka.OperationResult
	var operationErr error
	if request.ValidateOnly {
		result, operationErr = s.kafka.AlterClientQuota(r.Context(), s.activeCluster(r.Context()).Kafka, coreRequest)
	} else {
		var record storage.OperationRecord
		record, result, _, operationErr = s.reassignmentOperations.SubmitAlterClientQuota(r.Context(), s.operationIdentity(r, key), coreRequest)
		operationID = record.ID
	}
	details.Status = string(result.Status)
	if operationErr != nil {
		_ = s.recordQuotaAudit(r, operation+".result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordQuotaAudit(r, operation+".result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := operationResponse(result)
	response.OperationID = operationID
	writeJSON(w, http.StatusOK, response)
}

func (s Server) recordQuotaAudit(r *http.Request, operation string, details quotaAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	capability := access.CapabilityQuotaUpdate
	if details.Remove {
		capability = access.CapabilityQuotaDelete
	}
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "client_quota"
	event.TargetName = details.ConfigKey
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
