package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
)

const connectOffsetPreviewTTL = 5 * time.Minute

type connectOffsetPreviewRequest struct {
	Action  string             `json:"action"`
	Offsets []connectOffsetRow `json:"offsets,omitempty"`
}

type connectOffsetApplyRequest struct {
	PreviewToken string             `json:"preview_token"`
	Confirmation string             `json:"confirmation"`
	Offsets      []connectOffsetRow `json:"offsets,omitempty"`
}

type connectOffsetPreviewClaims struct {
	Subject       string `json:"sub"`
	ClusterID     string `json:"cluster_id"`
	EndpointHash  string `json:"endpoint_hash"`
	Connector     string `json:"connector"`
	Action        string `json:"action"`
	CurrentDigest string `json:"current_digest"`
	RequestDigest string `json:"request_digest"`
	ExpiresAt     int64  `json:"expires_at"`
}

type connectOutcomeUnknownError struct{ message string }

func (e connectOutcomeUnknownError) Error() string { return e.message }

func (s Server) handleKafkaConnectorOffsets(w http.ResponseWriter, r *http.Request, name string, parts []string) bool {
	switch {
	case len(parts) == 2 && parts[1] == "offsets" && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		s.handleKafkaConnectorOffsetsRead(w, r, name)
		return true
	case len(parts) == 3 && parts[1] == "offsets" && parts[2] == "preview" && r.Method == http.MethodPost:
		s.handleKafkaConnectorOffsetsPreview(w, r, name)
		return true
	case len(parts) == 3 && parts[1] == "offsets" && parts[2] == "apply" && r.Method == http.MethodPost:
		s.handleKafkaConnectorOffsetsApply(w, r, name)
		return true
	default:
		return false
	}
}

func (s Server) handleKafkaConnectorOffsetsRead(w http.ResponseWriter, r *http.Request, name string) {
	if !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectRead, access.Target{Resource: name}) {
		return
	}
	if !s.requireConnectOffsetsAPI(w, r) {
		return
	}
	offsets, err := s.connect.GetConnectorOffsets(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_offsets_failed", sanitizedOperationError(err))
		return
	}
	active := s.activeCluster(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"server_time": time.Now().UTC(), "connector": name, "endpoint_id": active.ConnectEndpoint.ID,
		"endpoint_name": active.ConnectEndpoint.Name, "offsets": encodeConnectOffsetRows(offsets.Offsets), "total": offsets.Total, "truncated": offsets.Truncated,
	})
}

func (s Server) handleKafkaConnectorOffsetsPreview(w http.ResponseWriter, r *http.Request, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectManageOffsets, access.Target{Resource: name}) {
		return
	}
	var input connectOffsetPreviewRequest
	if !readJSON(w, r, &input) {
		return
	}
	requested, ok := decodeAndValidateConnectOffsetInput(w, input.Action, input.Offsets)
	if !ok || !s.requireConnectOffsetsAPI(w, r) || !s.requireStoppedConnector(w, r, name) {
		return
	}
	current, err := s.connect.GetConnectorOffsets(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_offsets_preview_failed", sanitizedOperationError(err))
		return
	}
	details := connectOffsetAuditDetails(input.Action, len(requested), current.Total)
	if err := s.recordConnectAudit(r, "kafka_connect.offsets."+input.Action+".preview.intent", name, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record connector offset preview intent failed")
		return
	}
	expiresAt := time.Now().UTC().Add(connectOffsetPreviewTTL)
	token, err := s.signConnectOffsetPreview(r, name, input.Action, requested, current.Offsets, expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create connector offset preview failed")
		return
	}
	_ = s.recordConnectAudit(r, "kafka_connect.offsets."+input.Action+".preview.result", name, details, true, "")
	writeJSON(w, http.StatusOK, map[string]any{
		"server_time": time.Now().UTC(), "connector": name, "action": input.Action,
		"current": encodeConnectOffsetRows(current.Offsets), "current_total": current.Total, "requested": encodeConnectOffsetRows(requested),
		"confirmation": connectOffsetConfirmation(input.Action, name), "preview_token": token, "expires_at": expiresAt,
	})
}

func (s Server) handleKafkaConnectorOffsetsApply(w http.ResponseWriter, r *http.Request, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectManageOffsets, access.Target{Resource: name}) {
		return
	}
	var input connectOffsetApplyRequest
	if !readJSON(w, r, &input) {
		return
	}
	requested, decodeErr := decodeConnectOffsetRows(input.Offsets)
	if decodeErr != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_offsets", decodeErr.Error())
		return
	}
	claims, err := s.verifyConnectOffsetPreview(r, name, input.PreviewToken, requested)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	if !validateConnectOffsetInput(w, claims.Action, requested) {
		return
	}
	expected := connectOffsetConfirmation(claims.Action, name)
	if input.Confirmation != expected {
		writeAPIError(w, http.StatusBadRequest, "confirmation_mismatch", "confirmation must exactly match "+expected)
		return
	}
	if !s.requireConnectOffsetsAPI(w, r) || !s.requireStoppedConnector(w, r, name) {
		return
	}
	current, err := s.connect.GetConnectorOffsets(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil || offsetDigest(current.Offsets) != claims.CurrentDigest {
		writeAPIError(w, http.StatusConflict, "connect_offsets_preview_stale", "connector offsets changed; preview again")
		return
	}
	details := connectOffsetAuditDetails(claims.Action, len(requested), current.Total)
	record, proceed := s.beginConnectMutationWithConfirmation(w, r, "kafka_connect.offsets."+claims.Action, name, expected, input.Confirmation, details)
	if !proceed {
		return
	}
	if claims.Action == "alter" {
		err = s.connect.AlterConnectorOffsets(r.Context(), s.connectConfig(r.Context()), name, requested)
	} else {
		err = s.connect.ResetConnectorOffsets(r.Context(), s.connectConfig(r.Context()), name)
	}
	if err == nil && !s.verifyConnectOffsetConvergence(r.Context(), name, claims.Action, requested) {
		err = connectOutcomeUnknownError{message: "connector offset mutation was accepted but the resulting offsets could not be confirmed"}
	}
	s.finishConnectMutation(w, r, record, "kafka_connect.offsets."+claims.Action, name, details, err)
}

func (s Server) requireStoppedConnector(w http.ResponseWriter, r *http.Request, name string) bool {
	status, err := s.connect.ConnectorStatus(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_status_failed", sanitizedOperationError(err))
		return false
	}
	if !strings.EqualFold(status.State, "STOPPED") {
		writeAPIError(w, http.StatusConflict, "connector_must_be_stopped", "connector must be stopped before offsets are altered or reset")
		return false
	}
	return true
}

func (s Server) requireConnectOffsetsAPI(w http.ResponseWriter, r *http.Request) bool {
	reader, ok := s.connect.(kafkaConnectWorkerReader)
	if !ok {
		writeAPIError(w, http.StatusConflict, "connect_offsets_unsupported", "Kafka Connect worker capability discovery is unavailable")
		return false
	}
	info, err := reader.WorkerInfo(r.Context(), s.connectConfig(r.Context()))
	if err == nil && kafkaconnect.CapabilitiesForVersion(info.Version).ConnectorOffsets == kafkaconnect.CapabilityUnsupported {
		writeAPIError(w, http.StatusConflict, "connect_offsets_unsupported", "selected Kafka Connect worker does not support connector offsets")
		return false
	}
	return true
}

func decodeAndValidateConnectOffsetInput(w http.ResponseWriter, action string, rows []connectOffsetRow) ([]kafkaconnect.ConnectorOffset, bool) {
	offsets, err := decodeConnectOffsetRows(rows)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_offsets", err.Error())
		return nil, false
	}
	return offsets, validateConnectOffsetInput(w, action, offsets)
}

func validateConnectOffsetInput(w http.ResponseWriter, action string, offsets []kafkaconnect.ConnectorOffset) bool {
	if action != "alter" && action != "reset" {
		writeAPIError(w, http.StatusBadRequest, "invalid_offset_action", "action must be alter or reset")
		return false
	}
	if action == "reset" && len(offsets) != 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_offsets", "reset preview must not include offsets")
		return false
	}
	if action == "alter" && (len(offsets) == 0 || len(offsets) > 500) {
		writeAPIError(w, http.StatusBadRequest, "invalid_offsets", "alter preview requires between 1 and 500 offsets")
		return false
	}
	for _, item := range offsets {
		if len(item.Partition) == 0 || len(item.Offset) == 0 {
			writeAPIError(w, http.StatusBadRequest, "invalid_offsets", "every offset requires partition and offset fields")
			return false
		}
	}
	return true
}

func connectOffsetAuditDetails(action string, requested, current int) map[string]any {
	return map[string]any{"action": action, "requested_count": requested, "current_count": current}
}

func connectOffsetConfirmation(action, name string) string {
	return strings.ToUpper(action) + " OFFSETS " + name
}

func (s Server) signConnectOffsetPreview(r *http.Request, name, action string, requested, current []kafkaconnect.ConnectorOffset, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	claims := connectOffsetPreviewClaims{
		Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: active.Kafka.ID,
		EndpointHash: connectEndpointHash(active.KafkaConnectURL), Connector: name, Action: action,
		CurrentDigest: offsetDigest(current), RequestDigest: offsetDigest(requested), ExpiresAt: expiresAt.Unix(),
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyConnectOffsetPreview(r *http.Request, name, token string, offsets []kafkaconnect.ConnectorOffset) (connectOffsetPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || len(token) > 16384 {
		return connectOffsetPreviewClaims{}, fmt.Errorf("connector offset preview is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if payloadErr != nil || signatureErr != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return connectOffsetPreviewClaims{}, fmt.Errorf("connector offset preview is invalid")
	}
	var claims connectOffsetPreviewClaims
	if json.Unmarshal(payload, &claims) != nil {
		return connectOffsetPreviewClaims{}, fmt.Errorf("connector offset preview is invalid")
	}
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != active.Kafka.ID || claims.EndpointHash != connectEndpointHash(active.KafkaConnectURL) || claims.Connector != name || time.Now().UTC().Unix() > claims.ExpiresAt {
		return connectOffsetPreviewClaims{}, fmt.Errorf("connector offset preview context changed or expired")
	}
	if claims.Action == "alter" && claims.RequestDigest != offsetDigest(offsets) || claims.Action == "reset" && len(offsets) != 0 {
		return connectOffsetPreviewClaims{}, fmt.Errorf("connector offset request changed after preview")
	}
	return claims, nil
}

func (s Server) verifyConnectOffsetConvergence(ctx context.Context, name, action string, requested []kafkaconnect.ConnectorOffset) bool {
	expected := offsetDigest(requested)
	for attempt := 0; attempt < 6; attempt++ {
		current, err := s.connect.GetConnectorOffsets(ctx, s.connectConfig(ctx), name)
		if err == nil && (action == "reset" && current.Total == 0 || action == "alter" && offsetDigest(current.Offsets) == expected) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(200 * time.Millisecond):
		}
	}
	return false
}

func connectEndpointHash(value string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(value)))
	return hex.EncodeToString(digest[:])
}

func offsetDigest(offsets []kafkaconnect.ConnectorOffset) string {
	rows := make([]string, 0, len(offsets))
	for _, offset := range offsets {
		payload, _ := json.Marshal(offset)
		rows = append(rows, string(payload))
	}
	sort.Strings(rows)
	digest := sha256.Sum256([]byte(strings.Join(rows, "\n")))
	return hex.EncodeToString(digest[:])
}
