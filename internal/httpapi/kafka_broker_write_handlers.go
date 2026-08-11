package httpapi

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type brokerConfigAuditDetails struct {
	BrokerIDs    []int32  `json:"broker_ids"`
	SetKeys      []string `json:"set_keys,omitempty"`
	DeleteKeys   []string `json:"delete_keys,omitempty"`
	ValidateOnly bool     `json:"validate_only"`
	Status       string   `json:"status,omitempty"`
}

func (s Server) handleAlterBrokerConfigs(w http.ResponseWriter, r *http.Request) {
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
		return
	}
	var request AlterBrokerConfigsRequest
	if !readJSON(w, r, &request) {
		return
	}
	coreRequest := kafka.AlterBrokerConfigsRequest{BrokerIDs: request.BrokerIDs, Set: request.Set, Delete: request.Delete, ValidateOnly: request.ValidateOnly}
	details := brokerConfigAuditRequest(coreRequest)
	operation := "broker.config.apply"
	if request.ValidateOnly {
		operation = "broker.config.preview"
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
	if err := s.recordBrokerConfigAudit(r, operation+".intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}

	var operationID string
	var result kafka.OperationResult
	var err error
	if request.ValidateOnly {
		result, err = s.kafka.AlterBrokerConfigs(r.Context(), s.activeCluster(r.Context()).Kafka, coreRequest)
	} else {
		var record storage.OperationRecord
		record, result, _, err = s.reassignmentOperations.SubmitBrokerConfigs(r.Context(), s.operationIdentity(r, key), coreRequest)
		operationID = record.ID
	}
	details.Status = string(result.Status)
	if err != nil {
		_ = s.recordBrokerConfigAudit(r, operation+".result", details, false, sanitizedOperationError(err))
		response := operationResponse(result)
		response.OperationID = operationID
		writeJSON(w, http.StatusOK, response)
		return
	}
	if auditErr := s.recordBrokerConfigAudit(r, operation+".result", details, true, ""); auditErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := operationResponse(result)
	response.OperationID = operationID
	writeJSON(w, http.StatusOK, response)
}

func brokerConfigAuditRequest(request kafka.AlterBrokerConfigsRequest) brokerConfigAuditDetails {
	setKeys := make([]string, 0, len(request.Set))
	for key := range request.Set {
		setKeys = append(setKeys, key)
	}
	sort.Strings(setKeys)
	deleteKeys := append([]string(nil), request.Delete...)
	sort.Strings(deleteKeys)
	return brokerConfigAuditDetails{BrokerIDs: append([]int32(nil), request.BrokerIDs...), SetKeys: setKeys, DeleteKeys: deleteKeys, ValidateOnly: request.ValidateOnly}
}

func (s Server) recordBrokerConfigAudit(r *http.Request, operation string, details brokerConfigAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	names := make([]string, len(details.BrokerIDs))
	for i, id := range details.BrokerIDs {
		names[i] = strconv.FormatInt(int64(id), 10)
	}
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityBrokerAlterConfig, access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "broker_config"
	event.TargetName = strings.Join(names, ",")
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func sanitizedOperationError(err error) string {
	if details, ok := kafka.ErrorDetails(err); ok {
		return string(details.Code)
	}
	return "kafka_operation_failed"
}
