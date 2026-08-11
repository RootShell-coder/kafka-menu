package httpapi

import (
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
)

const deleteRecordsPreviewTTL = 5 * time.Minute

type deleteRecordsPreviewClaims struct {
	Subject    string                         `json:"sub"`
	ClusterID  string                         `json:"cluster_id"`
	Topic      string                         `json:"topic"`
	Partitions []DeleteRecordsPartitionResult `json:"partitions"`
	ExpiresAt  int64                          `json:"expires_at"`
}

type deleteRecordsAuditDetails struct {
	Topic      string                          `json:"topic"`
	Partitions []DeleteRecordsPartitionRequest `json:"partitions"`
	Status     string                          `json:"status,omitempty"`
}

func (s Server) handleDeleteRecordsPreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
		return
	}
	var request DeleteRecordsPreviewRequest
	if !readJSON(w, r, &request) {
		return
	}
	request.Topic = strings.TrimSpace(request.Topic)
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicDeleteRecords, access.Target{Topic: request.Topic}) {
		return
	}
	coreRequest := kafkaDeleteRecordsRequest(request, true)
	details := deleteRecordsAudit(request)
	if err := s.recordDeleteRecordsAudit(r, "topic.delete_records.preview.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	result, operationErr := s.kafka.DeleteRecords(r.Context(), s.activeCluster(r.Context()).Kafka, coreRequest)
	details.Status = string(result.Operation.Status)
	if operationErr != nil {
		_ = s.recordDeleteRecordsAudit(r, "topic.delete_records.preview.result", details, false, sanitizedOperationError(operationErr))
		writeJSON(w, http.StatusOK, deleteRecordsResponse(result, "", time.Time{}))
		return
	}
	expiresAt := time.Now().UTC().Add(deleteRecordsPreviewTTL)
	token, err := s.signDeleteRecordsPreview(r, result, expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create delete-records preview token failed")
		return
	}
	if err := s.recordDeleteRecordsAudit(r, "topic.delete_records.preview.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	writeJSON(w, http.StatusOK, deleteRecordsResponse(result, token, expiresAt))
}

func (s Server) handleDeleteRecordsApply(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.audit == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audit_unavailable", "audit storage is required for Kafka mutations")
		return
	}
	var request DeleteRecordsApplyRequest
	if !readJSON(w, r, &request) {
		return
	}
	claims, err := s.verifyDeleteRecordsPreview(r, request.PreviewToken)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	if request.ConfirmTopic != claims.Topic {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirm_topic must exactly match the previewed topic")
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityTopicDeleteRecords, access.Target{Topic: claims.Topic}) {
		return
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	previewRequest := DeleteRecordsPreviewRequest{Topic: claims.Topic}
	for _, boundary := range claims.Partitions {
		previewRequest.Partitions = append(previewRequest.Partitions, DeleteRecordsPartitionRequest{Partition: boundary.Partition, BeforeOffset: boundary.BeforeOffset})
	}
	details := deleteRecordsAudit(previewRequest)
	if err := s.recordDeleteRecordsAudit(r, "topic.delete_records.apply.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, result, _, operationErr := s.reassignmentOperations.SubmitDeleteRecords(r.Context(), s.operationIdentity(r, key), kafkaDeleteRecordsRequest(previewRequest, false))
	details.Status = string(result.Operation.Status)
	if operationErr != nil {
		_ = s.recordDeleteRecordsAudit(r, "topic.delete_records.apply.result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordDeleteRecordsAudit(r, "topic.delete_records.apply.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := deleteRecordsResponse(result, "", time.Time{})
	response.Result.OperationID = record.ID
	writeJSON(w, http.StatusOK, response)
}

func kafkaDeleteRecordsRequest(request DeleteRecordsPreviewRequest, previewOnly bool) kafka.DeleteRecordsRequest {
	result := kafka.DeleteRecordsRequest{Topic: request.Topic, PreviewOnly: previewOnly, Partitions: make([]kafka.DeleteRecordsPartitionRequest, 0, len(request.Partitions))}
	for _, partition := range request.Partitions {
		result.Partitions = append(result.Partitions, kafka.DeleteRecordsPartitionRequest{Partition: partition.Partition, BeforeOffset: partition.BeforeOffset})
	}
	return result
}

func deleteRecordsResponse(result kafka.DeleteRecordsResult, token string, expiresAt time.Time) DeleteRecordsResponse {
	response := DeleteRecordsResponse{Result: operationResponse(result.Operation), Topic: result.Topic, PreviewToken: token, ExpiresAt: expiresAt, Partitions: []DeleteRecordsPartitionResult{}}
	for _, partition := range result.Partitions {
		response.Partitions = append(response.Partitions, DeleteRecordsPartitionResult{Partition: partition.Partition, CurrentOldest: partition.CurrentOldest, LogEnd: partition.LogEnd, BeforeOffset: partition.BeforeOffset})
	}
	return response
}

func (s Server) signDeleteRecordsPreview(r *http.Request, result kafka.DeleteRecordsResult, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := deleteRecordsPreviewClaims{
		Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: s.activeCluster(r.Context()).Kafka.ID,
		Topic: result.Topic, ExpiresAt: expiresAt.Unix(), Partitions: deleteRecordsResponse(result, "", time.Time{}).Partitions,
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyDeleteRecordsPreview(r *http.Request, token string) (deleteRecordsPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token signature is invalid")
	}
	var claims deleteRecordsPreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token belongs to another principal")
	}
	if claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("active cluster changed after preview")
	}
	if time.Now().UTC().Unix() > claims.ExpiresAt {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token expired")
	}
	if claims.Topic == "" || len(claims.Partitions) == 0 {
		return deleteRecordsPreviewClaims{}, fmt.Errorf("preview token is incomplete")
	}
	return claims, nil
}

func deleteRecordsAudit(request DeleteRecordsPreviewRequest) deleteRecordsAuditDetails {
	details := deleteRecordsAuditDetails{Topic: request.Topic, Partitions: append([]DeleteRecordsPartitionRequest(nil), request.Partitions...)}
	sort.Slice(details.Partitions, func(i, j int) bool { return details.Partitions[i].Partition < details.Partitions[j].Partition })
	return details
}

func (s Server) recordDeleteRecordsAudit(r *http.Request, operation string, details deleteRecordsAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityTopicDeleteRecords, access.Target{ClusterID: cluster.ID, Topic: details.Topic})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "topic_records"
	event.TargetName = details.Topic
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
