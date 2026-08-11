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
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type clusterFeaturePreviewClaims struct {
	Subject   string                         `json:"sub"`
	ClusterID string                         `json:"cluster_id"`
	Plan      kafka.ClusterFeatureUpdatePlan `json:"plan"`
	ExpiresAt int64                          `json:"expires_at"`
}

func (s Server) handleClusterFeatureUpdatePreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireMutationAudit(w) {
		return
	}
	var request ClusterFeatureUpdateRequest
	if !readJSON(w, r, &request) {
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityClusterUpdateFeatures, access.Target{}) {
		return
	}
	updates := make([]kafka.ClusterFeatureUpdate, 0, len(request.Updates))
	for _, item := range request.Updates {
		updates = append(updates, kafka.ClusterFeatureUpdate{Name: item.Name, MaxVersionLevel: item.TargetLevel, AllowDowngrade: item.AllowDowngrade})
	}
	if err := s.recordClusterFeatureAudit(r, "cluster.update_features.preview.intent", request.Updates, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	plan, err := s.kafka.PlanClusterFeatureUpdates(r.Context(), s.activeCluster(r.Context()).Kafka, updates)
	if err != nil {
		_ = s.recordClusterFeatureAudit(r, "cluster.update_features.preview.result", request.Updates, false, sanitizedOperationError(err))
		writeKafkaOperationError(w, http.StatusBadRequest, "feature_preview_failed", "cluster feature preview failed", err)
		return
	}
	expiresAt := time.Now().UTC().Add(reassignmentPreviewTTL)
	token, err := s.signClusterFeaturePreview(r, plan, expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create feature preview token failed")
		return
	}
	_ = s.recordClusterFeatureAudit(r, "cluster.update_features.preview.result", request.Updates, true, "")
	writeJSON(w, http.StatusOK, clusterFeaturePreviewResponse(plan, token, expiresAt))
}

func (s Server) handleClusterFeatureUpdateApply(w http.ResponseWriter, r *http.Request) {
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
	var request ClusterFeatureUpdateApplyRequest
	if !readJSON(w, r, &request) {
		return
	}
	plan, err := s.verifyClusterFeaturePreview(r, request.PreviewToken)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	expected := clusterFeatureConfirmation(plan)
	if request.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityClusterUpdateFeatures, access.Target{}) {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	details := plannedFeatureInputs(plan)
	if err := s.recordClusterFeatureAudit(r, "cluster.update_features.intent", details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record operation intent failed")
		return
	}
	record, created, operationErr := s.reassignmentOperations.SubmitClusterFeatureUpdates(r.Context(), s.operationIdentity(r, key), plan)
	if record.ID == "" && operationErr != nil {
		writeAPIError(w, http.StatusInternalServerError, "operation_submit_failed", "persist durable operation failed")
		return
	}
	success, auditError := durableOperationAuditOutcome(record, operationErr)
	_ = s.recordClusterFeatureAudit(r, "cluster.update_features.result", details, success, auditError)
	writeJSON(w, http.StatusOK, DurableOperationResponse{Operation: durableOperationRow(record), Created: created})
}

func durableOperationAuditOutcome(record storage.OperationRecord, err error) (bool, string) {
	if err != nil {
		return false, reassignmentAuditError(err)
	}
	switch record.Status {
	case storage.OperationFailed:
		return false, "operation_failed"
	case storage.OperationPartial:
		return false, "partial_success"
	case storage.OperationOutcomeUnknown:
		return false, "outcome_unknown"
	default:
		return true, ""
	}
}

func (s Server) signClusterFeaturePreview(r *http.Request, plan kafka.ClusterFeatureUpdatePlan, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	claims := clusterFeaturePreviewClaims{Subject: principal.Source + "/" + principal.ID, ClusterID: s.activeCluster(r.Context()).Kafka.ID, Plan: plan, ExpiresAt: expiresAt.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signature := hmac.New(sha256.New, s.csrfSecret)
	_, _ = signature.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(signature.Sum(nil)), nil
}

func (s Server) verifyClusterFeaturePreview(r *http.Request, token string) (kafka.ClusterFeatureUpdatePlan, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("invalid feature preview token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("invalid feature preview token")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("invalid feature preview token")
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)) {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("invalid feature preview signature")
	}
	var claims clusterFeaturePreviewClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("invalid feature preview payload")
	}
	principal := s.currentPrincipal(r)
	if claims.Subject != principal.Source+"/"+principal.ID || claims.ClusterID != s.activeCluster(r.Context()).Kafka.ID {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("feature preview belongs to another session context")
	}
	if time.Now().Unix() > claims.ExpiresAt {
		return kafka.ClusterFeatureUpdatePlan{}, fmt.Errorf("feature preview expired")
	}
	return claims.Plan, nil
}

func clusterFeaturePreviewResponse(plan kafka.ClusterFeatureUpdatePlan, token string, expiresAt time.Time) ClusterFeatureUpdatePreviewResponse {
	response := ClusterFeatureUpdatePreviewResponse{Epoch: plan.Epoch, PreviewToken: token, ExpiresAt: expiresAt, Confirmation: clusterFeatureConfirmation(plan)}
	for _, item := range plan.Updates {
		response.Updates = append(response.Updates, ClusterFeaturePlannedUpdateRow{Name: item.Name, SupportedMin: item.SupportedMin, SupportedMax: item.SupportedMax, CurrentFinalized: item.CurrentFinalized, TargetLevel: item.TargetLevel, AllowDowngrade: item.AllowDowngrade})
	}
	return response
}
func clusterFeatureConfirmation(plan kafka.ClusterFeatureUpdatePlan) string {
	updates := append([]kafka.ClusterFeaturePlannedUpdate(nil), plan.Updates...)
	sort.Slice(updates, func(i, j int) bool { return updates[i].Name < updates[j].Name })
	parts := make([]string, len(updates))
	for i, item := range updates {
		parts[i] = fmt.Sprintf("%s=%d", item.Name, item.TargetLevel)
	}
	return fmt.Sprintf("UPDATE FEATURES epoch=%d %s", plan.Epoch, strings.Join(parts, ","))
}
func plannedFeatureInputs(plan kafka.ClusterFeatureUpdatePlan) []ClusterFeatureUpdateInput {
	result := make([]ClusterFeatureUpdateInput, 0, len(plan.Updates))
	for _, item := range plan.Updates {
		result = append(result, ClusterFeatureUpdateInput{Name: item.Name, TargetLevel: item.TargetLevel, AllowDowngrade: item.AllowDowngrade})
	}
	return result
}
func (s Server) recordClusterFeatureAudit(r *http.Request, operation string, updates []ClusterFeatureUpdateInput, success bool, errorMessage string) error {
	body, _ := json.Marshal(struct {
		Updates []ClusterFeatureUpdateInput `json:"updates"`
	}{updates})
	cluster := s.activeCluster(r.Context()).Kafka
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityClusterUpdateFeatures, access.Target{ClusterID: cluster.ID})
	event.ClusterID, event.ClusterName, event.Operation = cluster.ID, cluster.Name, operation
	event.TargetType, event.TargetName, event.RequestJSON = "cluster_features", cluster.ID, string(body)
	event.Success, event.ErrorMessage = success, errorMessage
	_, err := s.audit.RecordAuditEvent(r.Context(), event)
	return err
}
