package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type consumerOffsetPreviewClaims struct {
	Subject   string                                 `json:"sub"`
	ClusterID string                                 `json:"cluster_id"`
	GroupID   string                                 `json:"group_id"`
	Request   kafka.ResetConsumerGroupOffsetsRequest `json:"request"`
	Preview   kafka.ResetConsumerGroupOffsetsResult  `json:"preview"`
	ExpiresAt int64                                  `json:"expires_at"`
}

func (s Server) handleConsumerGroupMutationPath(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return false
	}
	tail := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/consumer-groups/"), "/")
	parts := strings.Split(tail, "/")
	if len(parts) == 0 {
		return false
	}
	groupID, err := url.PathUnescape(parts[0])
	if err != nil || strings.TrimSpace(groupID) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_path", "consumer group id is required")
		return true
	}
	groupID = strings.TrimSpace(groupID)
	switch {
	case len(parts) == 1 && r.Method == http.MethodDelete:
		s.handleConsumerGroupDelete(w, r, groupID)
		return true
	case len(parts) == 2 && parts[1] == "offset" && r.Method == http.MethodDelete:
		s.handleConsumerOffsetDelete(w, r, groupID)
		return true
	case len(parts) == 3 && parts[1] == "offset-delete" && parts[2] == "preview" && r.Method == http.MethodPost:
		s.handleConsumerOffsetDeletePreview(w, r, groupID)
		return true
	case len(parts) == 3 && parts[1] == "offset-delete" && parts[2] == "apply" && r.Method == http.MethodPost:
		s.handleConsumerOffsetDeleteApply(w, r, groupID)
		return true
	case len(parts) == 3 && parts[1] == "offset-reset" && parts[2] == "preview" && r.Method == http.MethodPost:
		s.handleConsumerOffsetResetPreview(w, r, groupID)
		return true
	case len(parts) == 3 && parts[1] == "offset-reset" && parts[2] == "apply" && r.Method == http.MethodPost:
		s.handleConsumerOffsetResetApply(w, r, groupID)
		return true
	case len(parts) == 3 && parts[1] == "members" && parts[2] == "remove" && r.Method == http.MethodPost:
		s.handleConsumerRemoveMembers(w, r, groupID)
		return true
	default:
		return false
	}
}

func (s Server) handleConsumerOffsetResetPreview(w http.ResponseWriter, r *http.Request, groupID string) {
	if !s.requireMutationAudit(w) {
		return
	}
	var input ConsumerOffsetResetRequest
	if !readJSON(w, r, &input) {
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupOffsetReset, access.Target{ConsumerGroup: groupID}) {
		return
	}
	request := kafka.ResetConsumerGroupOffsetsRequest{GroupID: groupID, Topic: strings.TrimSpace(input.Topic), Partitions: append([]int32(nil), input.Partitions...), Mode: kafka.OffsetResetMode(input.Mode), Offset: input.Offset, Timestamp: input.Timestamp, PreviewOnly: true}
	if err := s.recordConsumerAudit(r, "consumer_group.offset_reset.preview.intent", access.CapabilityConsumerGroupOffsetReset, groupID, request, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	preview, err := s.kafka.ResetConsumerGroupOffsets(r.Context(), s.activeCluster(r.Context()).Kafka, request)
	if err != nil {
		_ = s.recordConsumerAudit(r, "consumer_group.offset_reset.preview.result", access.CapabilityConsumerGroupOffsetReset, groupID, request, false, sanitizedOperationError(err))
		writeKafkaOperationError(w, http.StatusBadRequest, "offset_reset_preview_failed", "consumer offset reset preview failed", err)
		return
	}
	expires := time.Now().UTC().Add(reassignmentPreviewTTL)
	token, err := s.signConsumerOffsetPreview(r, groupID, request, preview, expires)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create offset preview token failed")
		return
	}
	_ = s.recordConsumerAudit(r, "consumer_group.offset_reset.preview.result", access.CapabilityConsumerGroupOffsetReset, groupID, request, true, "")
	writeJSON(w, http.StatusOK, consumerOffsetPreviewResponse(preview, token, expires))
}

func (s Server) handleConsumerOffsetResetApply(w http.ResponseWriter, r *http.Request, groupID string) {
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var input ConsumerMutationApplyRequest
	if !readJSON(w, r, &input) {
		return
	}
	claims, err := s.verifyConsumerOffsetPreview(r, input.PreviewToken)
	if err != nil || claims.GroupID != groupID {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", "invalid consumer offset preview")
		return
	}
	expected := consumerOffsetConfirmation(claims.Preview)
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupOffsetReset, access.Target{ConsumerGroup: groupID}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	_ = s.recordConsumerAudit(r, "consumer_group.offset_reset.intent", access.CapabilityConsumerGroupOffsetReset, groupID, claims.Request, true, "")
	record, created, operationErr := s.reassignmentOperations.SubmitConsumerOffsetReset(r.Context(), s.operationIdentity(r, key), claims.Request, claims.Preview)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordConsumerAudit(r, "consumer_group.offset_reset.result", access.CapabilityConsumerGroupOffsetReset, groupID, claims.Request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) handleConsumerOffsetDelete(w http.ResponseWriter, r *http.Request, groupID string) {
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var input ConsumerOffsetDeleteRequest
	if !readJSON(w, r, &input) {
		return
	}
	input.Topic = strings.TrimSpace(input.Topic)
	if input.Topic == "" || input.Partition < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_offset", "topic is required and partition must be non-negative")
		return
	}
	expected := fmt.Sprintf("DELETE OFFSET %s %s:%d", groupID, input.Topic, input.Partition)
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupOffsetReset, access.Target{ConsumerGroup: groupID, Topic: input.Topic}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	request := kafka.DeleteConsumerGroupOffsetRequest{GroupID: groupID, Topic: input.Topic, Partition: input.Partition}
	_ = s.recordConsumerAudit(r, "consumer_group.offset_delete.intent", access.CapabilityConsumerGroupOffsetReset, groupID, request, true, "")
	record, created, operationErr := s.reassignmentOperations.SubmitConsumerOffsetDelete(r.Context(), s.operationIdentity(r, key), request)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordConsumerAudit(r, "consumer_group.offset_delete.result", access.CapabilityConsumerGroupOffsetReset, groupID, request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) handleConsumerGroupDelete(w http.ResponseWriter, r *http.Request, groupID string) {
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var input ConsumerGroupDeleteRequest
	if !readJSON(w, r, &input) {
		return
	}
	expected := "DELETE GROUP " + groupID
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupDelete, access.Target{ConsumerGroup: groupID}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	request := kafka.DeleteConsumerGroupRequest{GroupID: groupID}
	_ = s.recordConsumerAudit(r, "consumer_group.delete.intent", access.CapabilityConsumerGroupDelete, groupID, request, true, "")
	record, created, operationErr := s.reassignmentOperations.SubmitConsumerGroupDelete(r.Context(), s.operationIdentity(r, key), request)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordConsumerAudit(r, "consumer_group.delete.result", access.CapabilityConsumerGroupDelete, groupID, request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) handleConsumerRemoveMembers(w http.ResponseWriter, r *http.Request, groupID string) {
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operations_unavailable", "durable Kafka operations are not configured")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var input ConsumerRemoveMembersRequest
	if !readJSON(w, r, &input) {
		return
	}
	ids := append([]string(nil), input.GroupInstanceIDs...)
	for i := range ids {
		ids[i] = strings.TrimSpace(ids[i])
	}
	sort.Strings(ids)
	if len(ids) == 0 || ids[0] == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_members", "at least one non-empty group instance id is required")
		return
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			writeAPIError(w, http.StatusBadRequest, "invalid_members", "group instance ids must be unique")
			return
		}
	}
	expected := fmt.Sprintf("REMOVE MEMBERS %s:%s", groupID, strings.Join(ids, ","))
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupRemoveMember, access.Target{ConsumerGroup: groupID}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	request := kafka.RemoveConsumerGroupMembersRequest{GroupID: groupID, GroupInstanceIDs: ids}
	_ = s.recordConsumerAudit(r, "consumer_group.remove_member.intent", access.CapabilityConsumerGroupRemoveMember, groupID, request, true, "")
	record, created, operationErr := s.reassignmentOperations.SubmitConsumerRemoveMembers(r.Context(), s.operationIdentity(r, key), request)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordConsumerAudit(r, "consumer_group.remove_member.result", access.CapabilityConsumerGroupRemoveMember, groupID, request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) signConsumerOffsetPreview(r *http.Request, groupID string, request kafka.ResetConsumerGroupOffsetsRequest, preview kafka.ResetConsumerGroupOffsetsResult, expires time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := consumerOffsetPreviewClaims{Subject: principal.Source + "/" + principal.ID, ClusterID: s.activeCluster(r.Context()).Kafka.ID, GroupID: groupID, Request: request, Preview: preview, ExpiresAt: expires.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}
func (s Server) verifyConsumerOffsetPreview(r *http.Request, token string) (consumerOffsetPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return consumerOffsetPreviewClaims{}, fmt.Errorf("invalid token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return consumerOffsetPreviewClaims{}, err
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return consumerOffsetPreviewClaims{}, err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return consumerOffsetPreviewClaims{}, fmt.Errorf("invalid signature")
	}
	var claims consumerOffsetPreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return claims, err
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != principal.Source+"/"+principal.ID || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID || time.Now().Unix() > claims.ExpiresAt {
		return claims, fmt.Errorf("preview context changed or expired")
	}
	return claims, nil
}
func consumerOffsetPreviewResponse(preview kafka.ResetConsumerGroupOffsetsResult, token string, expires time.Time) ConsumerOffsetResetPreviewResponse {
	response := ConsumerOffsetResetPreviewResponse{GroupID: preview.GroupID, Mode: string(preview.Mode), PreviewToken: token, ExpiresAt: expires, Confirmation: consumerOffsetConfirmation(preview)}
	for _, item := range preview.Offsets {
		response.Offsets = append(response.Offsets, ConsumerOffsetResetRow{Topic: item.Topic, Partition: item.Partition, Current: item.Current, LogEnd: item.LogEnd, NewOffset: item.NewOffset, Timestamp: item.Timestamp})
	}
	return response
}
func consumerOffsetConfirmation(preview kafka.ResetConsumerGroupOffsetsResult) string {
	return fmt.Sprintf("RESET %s %d OFFSETS", preview.GroupID, len(preview.Offsets))
}
func (s Server) recordConsumerAudit(r *http.Request, operation string, capability access.Capability, groupID string, request any, success bool, errorMessage string) error {
	body, _ := json.Marshal(request)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID, ConsumerGroup: groupID})
	event.ClusterID, event.ClusterName, event.Operation = cluster.ID, cluster.Name, operation
	event.TargetType, event.TargetName, event.RequestJSON = "consumer_group", groupID, string(body)
	event.Success, event.ErrorMessage = success, errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
