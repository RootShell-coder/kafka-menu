package httpapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type topicMutationAuditDetails struct {
	Partitions        int32    `json:"partitions,omitempty"`
	ReplicationFactor int16    `json:"replication_factor,omitempty"`
	SetKeys           []string `json:"set_keys,omitempty"`
	DeleteKeys        []string `json:"delete_keys,omitempty"`
	ValidateOnly      bool     `json:"validate_only,omitempty"`
	Status            string   `json:"status,omitempty"`
}

func (s Server) handleCreateTopic(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request CreateTopicRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Name = strings.TrimSpace(request.Name)
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicCreate, access.Target{Topic: request.Name}) {
		return
	}
	coreRequest := kafka.CreateTopicRequest{Name: request.Name, Partitions: request.Partitions, ReplicationFactor: request.ReplicationFactor, Configs: request.Configs, ValidateOnly: request.ValidateOnly}
	details := topicAuditDetails(request.Configs, nil, request.ValidateOnly)
	details.Partitions = request.Partitions
	details.ReplicationFactor = request.ReplicationFactor
	s.executeTopicMutation(w, r, access.CapabilityTopicCreate, "topic.create", request.Name, details, func() (kafka.OperationResult, error) {
		return s.kafka.CreateTopic(r.Context(), s.activeCluster(r.Context()).Kafka, coreRequest)
	}, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitCreateTopic(r.Context(), identity, coreRequest)
	})
}

func (s Server) handleTopicMutation(w http.ResponseWriter, r *http.Request) {
	topic, action, ok := topicMutationPath(w, r.URL.Path)
	if !ok {
		return
	}
	switch {
	case action == "" && r.Method == http.MethodDelete:
		s.handleDeleteTopic(w, r, topic)
	case action == "partitions" && r.Method == http.MethodPost:
		s.handleCreateTopicPartitions(w, r, topic)
	case action == "configs" && r.Method == http.MethodPatch:
		s.handleAlterTopicConfigs(w, r, topic)
	default:
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleDeleteTopic(w http.ResponseWriter, r *http.Request, topic string) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request DeleteTopicRequest
	if !readJSON(w, r, &request) {
		return
	}
	if request.ConfirmTopic != topic {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirm_topic must exactly match the topic")
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicDelete, access.Target{Topic: topic}) {
		return
	}
	s.executeTopicMutation(w, r, access.CapabilityTopicDelete, "topic.delete", topic, topicMutationAuditDetails{}, func() (kafka.OperationResult, error) {
		return s.kafka.DeleteTopic(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.DeleteTopicRequest{Name: topic})
	}, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitDeleteTopic(r.Context(), identity, kafka.DeleteTopicRequest{Name: topic})
	})
}

func (s Server) handleCreateTopicPartitions(w http.ResponseWriter, r *http.Request, topic string) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request CreatePartitionsRequest
	if !readJSON(w, r, &request) {
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicManagePartitions, access.Target{Topic: topic}) {
		return
	}
	details := topicMutationAuditDetails{Partitions: request.TotalPartitions, ValidateOnly: request.ValidateOnly}
	s.executeTopicMutation(w, r, access.CapabilityTopicManagePartitions, "topic.create_partitions", topic, details, func() (kafka.OperationResult, error) {
		return s.kafka.CreatePartitions(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.CreatePartitionsRequest{Name: topic, TotalPartitions: request.TotalPartitions, ValidateOnly: request.ValidateOnly})
	}, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitCreatePartitions(r.Context(), identity, kafka.CreatePartitionsRequest{Name: topic, TotalPartitions: request.TotalPartitions})
	})
}

func (s Server) handleAlterTopicConfigs(w http.ResponseWriter, r *http.Request, topic string) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request AlterTopicConfigsRequest
	if !readJSON(w, r, &request) {
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicAlterConfig, access.Target{Topic: topic}) {
		return
	}
	details := topicAuditDetails(request.Set, request.Delete, request.ValidateOnly)
	s.executeTopicMutation(w, r, access.CapabilityTopicAlterConfig, "topic.alter_config", topic, details, func() (kafka.OperationResult, error) {
		return s.kafka.AlterTopicConfigs(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.AlterTopicConfigsRequest{Name: topic, Configs: request.Set, DeleteKeys: request.Delete, ValidateOnly: request.ValidateOnly})
	}, func(identity operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error) {
		return s.reassignmentOperations.SubmitAlterTopicConfigs(r.Context(), identity, kafka.AlterTopicConfigsRequest{Name: topic, Configs: request.Set, DeleteKeys: request.Delete})
	})
}

func (s Server) executeTopicMutation(w http.ResponseWriter, r *http.Request, capability access.Capability, operation, topic string, details topicMutationAuditDetails, preview func() (kafka.OperationResult, error), submit func(operations.RequestIdentity) (storage.OperationRecord, kafka.OperationResult, bool, error)) {
	phase := ".apply"
	if details.ValidateOnly {
		phase = ".preview"
	}
	var key string
	if !details.ValidateOnly {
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
	if err := s.recordTopicMutationAudit(r, capability, operation+phase+".intent", topic, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	var operationID string
	var result kafka.OperationResult
	var operationErr error
	if details.ValidateOnly {
		result, operationErr = preview()
	} else {
		var record storage.OperationRecord
		record, result, _, operationErr = submit(s.operationIdentity(r, key))
		operationID = record.ID
	}
	details.Status = string(result.Status)
	if operationErr != nil {
		_ = s.recordTopicMutationAudit(r, capability, operation+phase+".result", topic, details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordTopicMutationAudit(r, capability, operation+phase+".result", topic, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := operationResponse(result)
	response.OperationID = operationID
	writeJSON(w, http.StatusOK, response)
}

func topicMutationPath(w http.ResponseWriter, path string) (string, string, bool) {
	tail := strings.Trim(strings.TrimPrefix(path, "/api/v1/topics/"), "/")
	parts := strings.Split(tail, "/")
	if len(parts) < 1 || len(parts) > 2 {
		writeAPIError(w, http.StatusNotFound, "not_found", "topic mutation path was not found")
		return "", "", false
	}
	topic, err := url.PathUnescape(parts[0])
	if err != nil || strings.TrimSpace(topic) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_path", "topic name is required")
		return "", "", false
	}
	action := ""
	if len(parts) == 2 {
		action = parts[1]
	}
	return topic, action, true
}

func topicAuditDetails(set map[string]string, deleteKeys []string, validateOnly bool) topicMutationAuditDetails {
	details := topicMutationAuditDetails{ValidateOnly: validateOnly, DeleteKeys: append([]string(nil), deleteKeys...)}
	for key := range set {
		details.SetKeys = append(details.SetKeys, key)
	}
	sort.Strings(details.SetKeys)
	sort.Strings(details.DeleteKeys)
	return details
}

func (s Server) requireMutationAudit(w http.ResponseWriter) bool {
	if s.audit != nil {
		return true
	}
	writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
	return false
}

func (s Server) recordTopicMutationAudit(r *http.Request, capability access.Capability, operation, topic string, details topicMutationAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID, Topic: topic})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "topic"
	event.TargetName = topic
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
