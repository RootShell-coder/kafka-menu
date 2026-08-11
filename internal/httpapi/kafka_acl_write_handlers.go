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

const aclDeletePreviewTTL = 5 * time.Minute

type aclDeletePreviewClaims struct {
	Subject   string            `json:"sub"`
	ClusterID string            `json:"cluster_id"`
	Binding   ACLBindingRequest `json:"binding"`
	Matches   []ACLRow          `json:"matches"`
	ExpiresAt int64             `json:"expires_at"`
}

type aclAuditDetails struct {
	Bindings []ACLBindingRequest `json:"bindings"`
	Count    int                 `json:"count"`
	Status   string              `json:"status,omitempty"`
}

func (s Server) handleCreateACLs(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request CreateACLsRequest
	if !readJSON(w, r, &request) {
		return
	}
	bindings := make([]kafka.ACLBinding, 0, len(request.Bindings))
	for _, input := range request.Bindings {
		binding := kafkaACLBinding(input)
		if !s.requireKafkaTargetAccess(w, r, access.CapabilityACLCreate, aclAccessTarget(binding)) {
			return
		}
		bindings = append(bindings, binding)
	}
	if s.reassignmentOperations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "operation_storage_unavailable", "durable operation storage is required for Kafka mutations")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	details := aclAuditDetails{Bindings: append([]ACLBindingRequest(nil), request.Bindings...), Count: len(request.Bindings)}
	if err := s.recordACLAudit(r, access.CapabilityACLCreate, "acl.create.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, result, _, operationErr := s.reassignmentOperations.SubmitCreateACLs(r.Context(), s.operationIdentity(r, key), kafka.CreateACLBatchRequest{Bindings: bindings})
	details.Status = string(result.Status)
	if operationErr != nil {
		_ = s.recordACLAudit(r, access.CapabilityACLCreate, "acl.create.result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordACLAudit(r, access.CapabilityACLCreate, "acl.create.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := operationResponse(result)
	response.OperationID = record.ID
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleACLDeletePreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request ACLDeletePreviewRequest
	if !readJSON(w, r, &request) {
		return
	}
	binding := kafkaACLBinding(request.Binding)
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityACLDelete, aclAccessTarget(binding)) {
		return
	}
	details := aclAuditDetails{Bindings: []ACLBindingRequest{request.Binding}}
	if err := s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.preview.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	result, operationErr := s.kafka.DeleteACL(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.DeleteACLRequest{Binding: binding, ValidateOnly: true})
	details.Count = len(result.Matches)
	details.Status = string(result.Operation.Status)
	if operationErr != nil {
		_ = s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.preview.result", details, false, sanitizedOperationError(operationErr))
		writeJSON(w, http.StatusOK, aclDeleteResponse(result, "", time.Time{}))
		return
	}
	if len(result.Matches) == 0 {
		if err := s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.preview.result", details, true, ""); err != nil {
			writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
			return
		}
		writeJSON(w, http.StatusOK, aclDeleteResponse(result, "", time.Time{}))
		return
	}
	expiresAt := time.Now().UTC().Add(aclDeletePreviewTTL)
	token, err := s.signACLDeletePreview(r, request.Binding, aclRows(result.Matches), expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create ACL preview token failed")
		return
	}
	if err := s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.preview.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	writeJSON(w, http.StatusOK, aclDeleteResponse(result, token, expiresAt))
}

func (s Server) handleDeleteACLApply(w http.ResponseWriter, r *http.Request) {
	if !s.requireMutationAudit(w) {
		return
	}
	var request ACLDeleteApplyRequest
	if !readJSON(w, r, &request) {
		return
	}
	claims, err := s.verifyACLDeletePreview(r, request.PreviewToken)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	expected := fmt.Sprintf("DELETE %d ACLS", len(claims.Matches))
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	binding := kafkaACLBinding(claims.Binding)
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityACLDelete, aclAccessTarget(binding)) {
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
	current, currentErr := s.kafka.DeleteACL(r.Context(), s.activeCluster(r.Context()).Kafka, kafka.DeleteACLRequest{Binding: binding, ValidateOnly: true})
	if currentErr != nil {
		writeJSON(w, http.StatusOK, aclDeleteResponse(current, "", time.Time{}))
		return
	}
	currentRows, _ := json.Marshal(aclRows(current.Matches))
	previewRows, _ := json.Marshal(claims.Matches)
	if !hmac.Equal(currentRows, previewRows) {
		writeAPIError(w, http.StatusConflict, "acl_preview_stale", "matching ACLs changed after preview; run preview again")
		return
	}
	details := aclAuditDetails{Bindings: []ACLBindingRequest{claims.Binding}, Count: len(claims.Matches)}
	if err := s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.apply.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, operation, _, operationErr := s.reassignmentOperations.SubmitDeleteACLs(r.Context(), s.operationIdentity(r, key), kafka.DeleteACLRequest{Binding: binding}, current.Matches)
	result := kafka.DeleteACLResult{Operation: operation, Deleted: len(current.Matches), Matches: append([]kafka.ACLBinding(nil), current.Matches...)}
	details.Status = string(operation.Status)
	if operationErr != nil {
		_ = s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.apply.result", details, false, sanitizedOperationError(operationErr))
	} else if err := s.recordACLAudit(r, access.CapabilityACLDelete, "acl.delete.apply.result", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation result failed")
		return
	}
	response := aclDeleteResponse(result, "", time.Time{})
	response.Result.OperationID = record.ID
	writeJSON(w, http.StatusOK, response)
}

func kafkaACLBinding(input ACLBindingRequest) kafka.ACLBinding {
	return kafka.ACLBinding{ResourceType: input.ResourceType, ResourceName: input.ResourceName, PatternType: input.PatternType, Principal: input.Principal, Host: input.Host, Operation: input.Operation, PermissionType: input.PermissionType}
}

func aclAccessTarget(binding kafka.ACLBinding) access.Target {
	target := access.Target{}
	switch strings.ToLower(strings.TrimSpace(binding.ResourceType)) {
	case "topic":
		target.Topic = binding.ResourceName
	case "group":
		target.ConsumerGroup = binding.ResourceName
	}
	return target
}

func aclDeleteResponse(result kafka.DeleteACLResult, token string, expiresAt time.Time) ACLDeleteResponse {
	return ACLDeleteResponse{Result: operationResponse(result.Operation), Matches: aclRows(result.Matches), Deleted: result.Deleted, PreviewToken: token, ExpiresAt: expiresAt}
}

func (s Server) signACLDeletePreview(r *http.Request, binding ACLBindingRequest, matches []ACLRow, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := aclDeletePreviewClaims{Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: s.activeCluster(r.Context()).Kafka.ID, Binding: binding, Matches: matches, ExpiresAt: expiresAt.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyACLDeletePreview(r *http.Request, token string) (aclDeletePreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	if payloadErr != nil || signatureErr != nil {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview token signature is invalid")
	}
	var claims aclDeletePreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview token is invalid")
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview context changed")
	}
	if time.Now().UTC().Unix() > claims.ExpiresAt || len(claims.Matches) == 0 {
		return aclDeletePreviewClaims{}, fmt.Errorf("preview token expired or has no matches")
	}
	return claims, nil
}

func (s Server) recordACLAudit(r *http.Request, capability access.Capability, operation string, details aclAuditDetails, success bool, errorMessage string) error {
	body, _ := json.Marshal(details)
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), capability, access.Target{ClusterID: cluster.ID})
	event.ClusterID = cluster.ID
	event.ClusterName = cluster.Name
	event.Operation = operation
	event.TargetType = "acl"
	event.TargetName = fmt.Sprintf("%d bindings", details.Count)
	event.RequestJSON = string(body)
	event.Success = success
	event.ErrorMessage = errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
