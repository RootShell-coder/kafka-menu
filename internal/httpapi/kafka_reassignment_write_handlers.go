package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/platform"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const reassignmentPreviewTTL = 5 * time.Minute

type reassignmentPreviewClaims struct {
	Subject   string                          `json:"sub"`
	ClusterID string                          `json:"cluster_id"`
	Plan      kafka.PartitionReassignmentPlan `json:"plan"`
	ExpiresAt int64                           `json:"expires_at"`
}

func (s Server) handleReassignmentPreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request ReassignmentPreviewRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Topic = strings.TrimSpace(request.Topic)
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicManagePartitions, access.Target{Topic: request.Topic}) {
		return
	}
	changes := make([]kafka.PartitionReassignmentChange, 0, len(request.Changes))
	for _, change := range request.Changes {
		changes = append(changes, kafka.PartitionReassignmentChange{Partition: change.Partition, TargetReplicas: append([]int32(nil), change.TargetReplicas...)})
	}
	if err := s.recordReassignmentAudit(r, "partition_reassignment.preview.intent", request.Topic, request.Changes, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	plan, err := s.kafka.PlanPartitionReassignment(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.PartitionReassignmentRequest{Topic: request.Topic, Changes: changes})
	if err != nil {
		_ = s.recordReassignmentAudit(r, "partition_reassignment.preview.result", request.Topic, request.Changes, false, sanitizedOperationError(err))
		writeKafkaOperationError(w, http.StatusBadRequest, "reassignment_preview_failed", "partition reassignment preview failed", err)
		return
	}
	expiresAt := time.Now().UTC().Add(reassignmentPreviewTTL)
	token, err := s.signReassignmentPreview(r, plan, expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create reassignment preview token failed")
		return
	}
	if err := s.recordReassignmentAudit(r, "partition_reassignment.preview.result", request.Topic, request.Changes, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	writeJSON(w, http.StatusOK, reassignmentPlanResponse(plan, token, expiresAt))
}

func (s Server) handleReassignmentStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable reassignment operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request ReassignmentStartRequest
	if !readJSON(w, r, &request) {
		return
	}
	claims, err := s.verifyReassignmentPreview(r, request.PreviewToken)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	if request.ConfirmTopic != claims.Plan.Topic {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirm_topic must exactly match the previewed topic")
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicManagePartitions, access.Target{Topic: claims.Plan.Topic}) {
		return
	}
	idempotencyKey, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	identity := s.operationIdentity(r, idempotencyKey)
	details := planChangesAsRequests(claims.Plan)
	if err := s.recordReassignmentAudit(r, "partition_reassignment.start.intent", claims.Plan.Topic, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, created, operationErr := s.reassignmentOperations.SubmitAlter(r.Context(), identity, claims.Plan)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	_ = s.recordReassignmentAudit(r, "partition_reassignment.start.result", claims.Plan.Topic, details, operationErr == nil, reassignmentAuditError(operationErr))
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) handleReassignmentCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable reassignment operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request ReassignmentCancelRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	expected := fmt.Sprintf("CANCEL %s:%s", request.Topic, joinInt32(request.Partitions))
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicManagePartitions, access.Target{Topic: request.Topic}) {
		return
	}
	idempotencyKey, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	changes := make([]ReassignmentChangeRequest, 0, len(request.Partitions))
	for _, partition := range request.Partitions {
		changes = append(changes, ReassignmentChangeRequest{Partition: partition})
	}
	if err := s.recordReassignmentAudit(r, "partition_reassignment.cancel.intent", request.Topic, changes, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, created, operationErr := s.reassignmentOperations.SubmitCancel(r.Context(), s.operationIdentity(r, idempotencyKey), kafka.CancelPartitionReassignmentsRequest{Topic: request.Topic, Partitions: request.Partitions})
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	_ = s.recordReassignmentAudit(r, "partition_reassignment.cancel.result", request.Topic, changes, operationErr == nil, reassignmentAuditError(operationErr))
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func reassignmentAuditError(err error) string {
	if err == nil {
		return ""
	}
	return sanitizedOperationError(err)
}

func (s Server) handleOperations(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	response := OperationsResponse{ServerTime: time.Now().UTC(), Operations: []DurableOperationRow{}}
	if s.operations == nil {
		writeJSON(w, http.StatusOK, response)
		return
	}
	principal := s.currentPrincipal(r)
	cluster := s.activeCluster(r.Context()).Kafka
	request, ok := parseOperationListRequest(w, r, cluster.ID, principal.Source, principal.ID)
	if !ok {
		return
	}
	ctx := r.Context()
	cancel := func() {}
	if request.Timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, request.Timeout)
	}
	defer cancel()
	page, err := s.operations.ListOperationsPage(ctx, request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "operations_unavailable", "list durable operations failed")
		return
	}
	for _, record := range page.Operations {
		response.Operations = append(response.Operations, durableOperationRow(record))
	}
	response.Total = page.Total
	if page.Next != nil {
		response.NextPageToken = encodeOperationCursor(*page.Next, request.Descending, request.FieldMask)
	}
	writeListJSON(w, http.StatusOK, response, "operations", listQuery{Fields: request.FieldMask})
}

func reassignmentPlanResponse(plan kafka.PartitionReassignmentPlan, token string, expiresAt time.Time) ReassignmentPlanResponse {
	response := ReassignmentPlanResponse{Topic: plan.Topic, PreviewToken: token, ExpiresAt: expiresAt, Changes: []ReassignmentPlanChangeRow{}}
	for _, change := range plan.Changes {
		response.Changes = append(response.Changes, ReassignmentPlanChangeRow{
			Partition:        change.Partition,
			CurrentReplicas:  append([]int32{}, change.CurrentReplicas...),
			TargetReplicas:   append([]int32{}, change.TargetReplicas...),
			AddingReplicas:   append([]int32{}, change.AddingReplicas...),
			RemovingReplicas: append([]int32{}, change.RemovingReplicas...),
		})
	}
	return response
}

func (s Server) signReassignmentPreview(r *http.Request, plan kafka.PartitionReassignmentPlan, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := reassignmentPreviewClaims{Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: s.activeCluster(r.Context()).Kafka.ID, Plan: plan, ExpiresAt: expiresAt.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyReassignmentPreview(r *http.Request, token string) (reassignmentPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	if payloadErr != nil || signatureErr != nil {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview token signature is invalid")
	}
	var claims reassignmentPreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview context changed")
	}
	if time.Now().UTC().Unix() > claims.ExpiresAt || claims.Plan.Topic == "" || len(claims.Plan.Changes) == 0 {
		return reassignmentPreviewClaims{}, fmt.Errorf("preview token expired or is incomplete")
	}
	return claims, nil
}

func (s Server) operationIdentity(r *http.Request, key string) operations.RequestIdentity {
	principal := s.currentPrincipal(r)
	cluster := s.activeCluster(r.Context()).Kafka
	metadata := platform.RequestMetadataFromContext(r.Context())
	return operations.RequestIdentity{PrincipalSource: principal.Source, PrincipalID: principal.ID, RequestID: metadata.RequestID, ClusterID: cluster.ID, ClusterName: cluster.Name, IdempotencyKey: key}
}

func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) < 8 || len(key) > 128 {
		writeAPIError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key must contain 8 through 128 characters")
		return "", false
	}
	for _, char := range key {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || strings.ContainsRune("._:-", char)) {
			writeAPIError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key contains unsupported characters")
			return "", false
		}
	}
	return key, true
}

func durableOperationRow(record storage.OperationRecord) DurableOperationRow {
	return DurableOperationRow{ID: record.ID, IdempotencyKey: record.IdempotencyKey, PrincipalSource: record.PrincipalSource, PrincipalID: record.PrincipalID, RequestID: record.RequestID, ClusterID: record.ClusterID, ClusterName: record.ClusterName, Operation: record.Operation, Status: string(record.Status), TargetJSON: record.TargetJSON, ResultJSON: record.ResultJSON, ErrorMessage: record.ErrorMessage, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt, StartedAt: record.StartedAt, CompletedAt: record.CompletedAt}
}

func (s Server) recordReassignmentAudit(r *http.Request, operation, topic string, changes []ReassignmentChangeRequest, success bool, errorMessage string) error {
	body, _ := json.Marshal(struct {
		Topic   string                      `json:"topic"`
		Changes []ReassignmentChangeRequest `json:"changes"`
	}{Topic: topic, Changes: changes})
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityTopicManagePartitions, access.Target{ClusterID: cluster.ID, Topic: topic})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "partition_reassignment"
	event.TargetName = topic
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}

func planChangesAsRequests(plan kafka.PartitionReassignmentPlan) []ReassignmentChangeRequest {
	result := make([]ReassignmentChangeRequest, 0, len(plan.Changes))
	for _, change := range plan.Changes {
		result = append(result, ReassignmentChangeRequest{Partition: change.Partition, TargetReplicas: change.TargetReplicas})
	}
	return result
}
func joinInt32(values []int32) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = fmt.Sprint(value)
	}
	return strings.Join(parts, ",")
}
