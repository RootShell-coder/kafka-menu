package httpapi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) beginConnectMutation(w http.ResponseWriter, r *http.Request, operation, name, confirmation string, details any) (storage.OperationRecord, bool) {
	return s.beginConnectMutationWithConfirmation(w, r, operation, name, name, confirmation, details)
}

func (s Server) beginConnectMutationWithConfirmation(w http.ResponseWriter, r *http.Request, operation, name, expectedConfirmation, confirmation string, details any) (storage.OperationRecord, bool) {
	capability := connectMutationCapability(operation)
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, capability, access.Target{}) {
		return storage.OperationRecord{}, false
	}
	if s.operations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka Connect mutations")
		return storage.OperationRecord{}, false
	}
	var configurationError string
	if !s.requireKafkaConnect(r.Context(), &configurationError) {
		writeAPIError(w, http.StatusServiceUnavailable, "kafka_connect_unavailable", configurationError)
		return storage.OperationRecord{}, false
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return storage.OperationRecord{}, false
	}
	if confirmation != expectedConfirmation {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expectedConfirmation)
		return storage.OperationRecord{}, false
	}
	identity := s.operationIdentity(r, key)
	target, _ := json.Marshal(map[string]any{"connector": name, "details": details})
	record := storage.OperationRecord{ID: connectOperationID(), IdempotencyKey: key, PrincipalSource: identity.PrincipalSource, PrincipalID: identity.PrincipalID, RequestID: identity.RequestID, ClusterID: identity.ClusterID, ClusterName: identity.ClusterName, Operation: operation, TargetJSON: string(target)}
	stored, created, err := s.operations.CreateOperation(r.Context(), record)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_create_failed", "create durable Kafka Connect operation failed")
		return storage.OperationRecord{}, false
	}
	if !created {
		s.writeExistingConnectOperation(w, r, stored)
		return stored, false
	}
	if err := s.recordConnectAudit(r, operation+".intent", name, details, true, ""); err != nil {
		ctx, cancel := s.connectPersistenceContext(r)
		defer cancel()
		_, _ = s.operations.UpdateOperation(ctx, stored.ID, storage.OperationFailed, "{}", "record operation intent failed")
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record Kafka Connect operation intent failed")
		return storage.OperationRecord{}, false
	}
	ctx, cancel := s.connectPersistenceContext(r)
	defer cancel()
	stored, err = s.operations.UpdateOperation(ctx, stored.ID, storage.OperationRunning, "{}", "")
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_update_failed", "start durable Kafka Connect operation failed")
		return storage.OperationRecord{}, false
	}
	return stored, true
}

func (s Server) writeExistingConnectOperation(w http.ResponseWriter, r *http.Request, stored storage.OperationRecord) {
	if stored.Status == storage.OperationSucceeded {
		if !s.reconcileConnectResultAudit(r, stored) {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "Kafka Connect result audit is still pending")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"success": true, "created": false, "operation_id": stored.ID, "status": stored.Status})
		return
	}
	if stored.Status == storage.OperationFailed {
		_ = s.reconcileConnectResultAudit(r, stored)
	}
	if stored.Status == storage.OperationRunning && time.Since(stored.UpdatedAt) > 2*s.requestLimit {
		ctx, cancel := s.connectPersistenceContext(r)
		defer cancel()
		if updated, err := s.operations.UpdateOperation(ctx, stored.ID, storage.OperationOutcomeUnknown, stored.ResultJSON, "Kafka Connect outcome requires operator reconciliation"); err == nil {
			stored = updated
		}
	}
	message := stored.ErrorMessage
	if message == "" {
		message = "Kafka Connect operation is already in status " + string(stored.Status)
	}
	writeAPIError(w, http.StatusConflict, "operation_not_replayable", message)
}

func (s Server) reconcileConnectResultAudit(r *http.Request, stored storage.OperationRecord) bool {
	var result struct {
		AuditPending bool `json:"audit_pending"`
	}
	if json.Unmarshal([]byte(stored.ResultJSON), &result) != nil || !result.AuditPending {
		return true
	}
	var target struct {
		Connector string          `json:"connector"`
		Details   json.RawMessage `json:"details"`
	}
	if json.Unmarshal([]byte(stored.TargetJSON), &target) != nil || target.Connector == "" {
		return false
	}
	success := stored.Status == storage.OperationSucceeded
	if err := s.recordConnectAudit(r, stored.Operation+".result", target.Connector, target.Details, success, stored.ErrorMessage); err != nil {
		return false
	}
	resultJSON, _ := json.Marshal(map[string]any{"success": success, "audit_pending": false})
	ctx, cancel := s.connectPersistenceContext(r)
	defer cancel()
	_, err := s.operations.UpdateOperation(ctx, stored.ID, stored.Status, string(resultJSON), stored.ErrorMessage)
	return err == nil
}

func (s Server) finishConnectMutation(w http.ResponseWriter, r *http.Request, record storage.OperationRecord, operation, name string, details any, operationErr error) {
	success := operationErr == nil
	errorMessage := ""
	if operationErr != nil {
		errorMessage = sanitizedOperationError(operationErr)
	}
	status := storage.OperationSucceeded
	var outcomeUnknown connectOutcomeUnknownError
	if errors.As(operationErr, &outcomeUnknown) {
		status = storage.OperationOutcomeUnknown
	} else if operationErr != nil {
		status = storage.OperationFailed
	}
	resultJSON, _ := json.Marshal(map[string]any{"success": success, "audit_pending": true})
	ctx, cancel := s.connectPersistenceContext(r)
	updated, err := s.operations.UpdateOperation(ctx, record.ID, status, string(resultJSON), errorMessage)
	cancel()
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_update_failed", "complete durable Kafka Connect operation failed")
		return
	}
	if err := s.recordConnectAudit(r, operation+".result", name, details, success, errorMessage); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "Kafka Connect operation completed but result audit is pending")
		return
	}
	resultJSON, _ = json.Marshal(map[string]any{"success": success, "audit_pending": false})
	ctx, cancel = s.connectPersistenceContext(r)
	_, _ = s.operations.UpdateOperation(ctx, updated.ID, status, string(resultJSON), errorMessage)
	cancel()
	if operationErr != nil {
		if status == storage.OperationOutcomeUnknown {
			writeAPIError(w, http.StatusConflict, "kafka_connect_outcome_unknown", errorMessage)
			return
		}
		writeAPIError(w, http.StatusBadGateway, "kafka_connect_failed", errorMessage)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "created": true, "operation_id": record.ID, "status": status})
}

func (s Server) recordConnectAudit(r *http.Request, operation, name string, details any, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), connectMutationCapability(operation), access.Target{ClusterID: cluster.ID})
	event.ClusterID, event.ClusterName, event.Operation = cluster.ID, cluster.Name, operation
	event.TargetType, event.TargetName, event.RequestJSON = "kafka_connector", name, string(body)
	event.Success, event.ErrorMessage = success, errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func connectMutationCapability(operation string) access.Capability {
	switch {
	case operation == "kafka_connect.create" || operation == "kafka_connect.create.intent" || operation == "kafka_connect.create.result":
		return access.CapabilityKafkaConnectCreate
	case strings.HasPrefix(operation, "kafka_connect.update"):
		return access.CapabilityKafkaConnectUpdate
	case operation == "kafka_connect.delete" || operation == "kafka_connect.delete.intent" || operation == "kafka_connect.delete.result":
		return access.CapabilityKafkaConnectDelete
	case strings.HasPrefix(operation, "kafka_connect.offsets."):
		return access.CapabilityKafkaConnectManageOffsets
	case strings.HasPrefix(operation, "kafka_connect.plugin.install"):
		return access.CapabilityKafkaConnectInstallPlugin
	case strings.HasPrefix(operation, "kafka_connect.plugin.remove"):
		return access.CapabilityKafkaConnectRemovePlugin
	default:
		return access.CapabilityKafkaConnectControlState
	}
}

func (s Server) connectPersistenceContext(r *http.Request) (context.Context, context.CancelFunc) {
	timeout := s.requestLimit
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return context.WithTimeout(context.WithoutCancel(r.Context()), timeout)
}
func connectOperationID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return fmt.Sprintf("connect-%d", time.Now().UnixNano())
	}
	return "connect-" + hex.EncodeToString(value[:])
}
func configKeyDetails(config map[string]string) map[string]any {
	keys := make([]string, 0, len(config))
	for key := range config {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return map[string]any{"config_keys": keys, "config_key_count": len(keys)}
}
