package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type scramAuditDetails struct {
	User       string `json:"user"`
	Mechanism  string `json:"mechanism"`
	Iterations int32  `json:"iterations,omitempty"`
	Status     string `json:"status,omitempty"`
}

func (s Server) handleUpsertSCRAMCredential(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request UpsertSCRAMCredentialRequest
	if !readJSON(w, r, &request) {
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilitySCRAMUpdate, access.Target{}) {
		return
	}
	password, err := base64.StdEncoding.DecodeString(request.PasswordBase64)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_scram_request", "password_base64 must contain standard base64")
		return
	}
	defer clear(password)
	details := scramAuditDetails{User: strings.TrimSpace(request.User), Mechanism: strings.TrimSpace(request.Mechanism), Iterations: request.Iterations}
	s.executeSCRAMMutation(w, r, "scram.upsert", details, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitUpsertSCRAM(r.Context(), identity, kafka.UpsertSCRAMCredentialRequest{User: request.User, Mechanism: request.Mechanism, Iterations: request.Iterations, Password: password})
	})
}

func (s Server) handleDeleteSCRAMCredential(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request DeleteSCRAMCredentialRequest
	if !readJSON(w, r, &request) {
		return
	}
	expected := strings.TrimSpace(request.User) + ":" + strings.TrimSpace(request.Mechanism)
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match user:mechanism")
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilitySCRAMDelete, access.Target{}) {
		return
	}
	details := scramAuditDetails{User: strings.TrimSpace(request.User), Mechanism: strings.TrimSpace(request.Mechanism)}
	s.executeSCRAMMutation(w, r, "scram.delete", details, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitDeleteSCRAM(r.Context(), identity, kafka.DeleteSCRAMCredentialRequest{User: request.User, Mechanism: request.Mechanism})
	})
}

func (s Server) executeSCRAMMutation(w http.ResponseWriter, r *http.Request, operation string, details scramAuditDetails, submit func(operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error)) {
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	if err := s.recordSCRAMAudit(r, operation+".intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, result, _, operationErr := submit(s.operationIdentity(r, key))
	details.Status = string(result.Status)
	if operationErr != nil {
		_ = s.recordSCRAMAudit(r, operation+".result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordSCRAMAudit(r, operation+".result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := operationResponse(result)
	response.OperationID = record.ID
	writeJSON(w, http.StatusOK, response)
}

func (s Server) recordSCRAMAudit(r *http.Request, operation string, details scramAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), scramMutationCapability(operation), access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "scram_credential"
	event.TargetName = details.User + ":" + details.Mechanism
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func scramMutationCapability(operation string) access.Capability {
	if strings.HasPrefix(operation, "scram.delete") {
		return access.CapabilitySCRAMDelete
	}
	return access.CapabilitySCRAMUpdate
}
