package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type consumerOffsetDeletePreviewClaims struct {
	Subject   string                                 `json:"sub"`
	ClusterID string                                 `json:"cluster_id"`
	Request   kafka.DeleteConsumerGroupOffsetRequest `json:"request"`
	Current   int64                                  `json:"current"`
	LogEnd    int64                                  `json:"log_end"`
	Lag       int64                                  `json:"lag"`
	ExpiresAt int64                                  `json:"expires_at"`
}

func (s Server) handleConsumerOffsetDeletePreview(w http.ResponseWriter, r *http.Request, groupID string) {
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
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupOffsetReset, access.Target{ConsumerGroup: groupID, Topic: input.Topic}) {
		return
	}
	offsets, err := s.kafka.ListConsumerGroupOffsets(r.Context(), s.activeCluster(r.Context()).Kafka, groupID)
	if err != nil {
		writeKafkaOperationError(w, http.StatusBadGateway, "offset_delete_preview_failed", "load committed offset preview failed", err)
		return
	}
	var selected *kafka.GroupOffsetSummary
	for i := range offsets {
		if offsets[i].Topic == input.Topic && offsets[i].Partition == input.Partition {
			selected = &offsets[i]
			break
		}
	}
	if selected == nil {
		writeAPIError(w, http.StatusNotFound, "offset_not_found", "committed offset no longer exists")
		return
	}
	request := kafka.DeleteConsumerGroupOffsetRequest{GroupID: groupID, Topic: input.Topic, Partition: input.Partition}
	expires := time.Now().UTC().Add(reassignmentPreviewTTL)
	claims := consumerOffsetDeletePreviewClaims{Request: request, Current: selected.Current, LogEnd: selected.LogEnd, Lag: selected.Lag, ExpiresAt: expires.Unix()}
	token, err := s.signConsumerOffsetDeletePreview(r, claims)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create offset deletion preview token failed")
		return
	}
	confirmation := consumerOffsetDeleteConfirmation(request)
	_ = s.recordConsumerAudit(r, "consumer_group.offset_delete.preview", access.CapabilityConsumerGroupOffsetReset, groupID, request, true, "")
	writeJSON(w, http.StatusOK, ConsumerOffsetDeletePreviewResponse{GroupID: groupID, Topic: input.Topic, Partition: input.Partition, Current: selected.Current, LogEnd: selected.LogEnd, Lag: selected.Lag, PreviewToken: token, ExpiresAt: expires, Confirmation: confirmation})
}

func (s Server) handleConsumerOffsetDeleteApply(w http.ResponseWriter, r *http.Request, groupID string) {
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
	claims, err := s.verifyConsumerOffsetDeletePreview(r, input.PreviewToken)
	if err != nil || claims.Request.GroupID != groupID {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", "invalid consumer offset deletion preview")
		return
	}
	expected := consumerOffsetDeleteConfirmation(claims.Request)
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityConsumerGroupOffsetReset, access.Target{ConsumerGroup: groupID, Topic: claims.Request.Topic}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	_ = s.recordConsumerAudit(r, "consumer_group.offset_delete.intent", access.CapabilityConsumerGroupOffsetReset, groupID, claims.Request, true, "")
	record, created, operationErr := s.reassignmentOperations.SubmitConsumerOffsetDelete(r.Context(), s.operationIdentity(r, key), claims.Request)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordConsumerAudit(r, "consumer_group.offset_delete.result", access.CapabilityConsumerGroupOffsetReset, groupID, claims.Request, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func (s Server) signConsumerOffsetDeletePreview(r *http.Request, claims consumerOffsetDeletePreviewClaims) (string, error) {
	principal := s.currentPrincipal(r)
	claims.Subject = principal.Source + "/" + principal.ID
	claims.ClusterID = s.activeCluster(r.Context()).Kafka.ID
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyConsumerOffsetDeletePreview(r *http.Request, token string) (consumerOffsetDeletePreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return consumerOffsetDeletePreviewClaims{}, fmt.Errorf("invalid token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return consumerOffsetDeletePreviewClaims{}, err
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return consumerOffsetDeletePreviewClaims{}, err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return consumerOffsetDeletePreviewClaims{}, fmt.Errorf("invalid signature")
	}
	var claims consumerOffsetDeletePreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return claims, err
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != principal.Source+"/"+principal.ID || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID || time.Now().Unix() > claims.ExpiresAt {
		return claims, fmt.Errorf("preview context changed or expired")
	}
	return claims, nil
}

func consumerOffsetDeleteConfirmation(request kafka.DeleteConsumerGroupOffsetRequest) string {
	return fmt.Sprintf("DELETE OFFSET %s %s:%d", request.GroupID, request.Topic, request.Partition)
}
