package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func (s Server) handlePreferredLeaderElection(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request PreferredLeaderElectionRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	expected := fmt.Sprintf("ELECT %s:%s", request.Topic, joinInt32(request.Partitions))
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityBrokerElectLeader, access.Target{Topic: request.Topic}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	if err := s.recordLeadershipAudit(r, access.CapabilityBrokerElectLeader, "broker.elect_leader.intent", request, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, created, operationErr := s.reassignmentOperations.SubmitPreferredLeaders(r.Context(), s.operationIdentity(r, key), kafka.ElectPreferredLeadersRequest{Topic: request.Topic, Partitions: request.Partitions})
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordLeadershipAudit(r, access.CapabilityBrokerElectLeader, "broker.elect_leader.result", request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) handleUncleanLeaderElection(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request PreferredLeaderElectionRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	expected := fmt.Sprintf("I ACCEPT DATA LOSS UNCLEAN ELECT %s:%s", request.Topic, joinInt32(request.Partitions))
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityBrokerElectUncleanLeader, access.Target{Topic: request.Topic}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	if err := s.recordLeadershipAudit(r, access.CapabilityBrokerElectUncleanLeader, "broker.elect_unclean_leader.intent", request, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	identity := s.operationIdentity(r, key)
	record, created, operationErr := s.reassignmentOperations.SubmitUncleanLeaders(r.Context(), identity, kafka.ElectUncleanLeadersRequest{Topic: request.Topic, Partitions: request.Partitions})
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordLeadershipAudit(r, access.CapabilityBrokerElectUncleanLeader, "broker.elect_unclean_leader.result", request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) recordLeadershipAudit(r *http.Request, capability access.Capability, operation string, request PreferredLeaderElectionRequest, success bool, errorMessage string) error {
	body, _ := json.Marshal(struct {
		Topic      string  `json:"topic"`
		Partitions []int32 `json:"partitions"`
	}{Topic: request.Topic, Partitions: request.Partitions})
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID, Topic: request.Topic})
	event.ClusterID, event.ClusterName, event.Operation = cluster.ID, cluster.Name, operation
	event.TargetType, event.TargetName, event.RequestJSON = "topic_partitions", request.Topic, string(body)
	event.Success, event.ErrorMessage = success, errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
