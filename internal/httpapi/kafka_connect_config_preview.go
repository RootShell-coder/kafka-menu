package httpapi

import (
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

const connectConfigPreviewTTL = 5 * time.Minute

type connectConfigPreviewClaims struct {
	Subject         string   `json:"sub"`
	ClusterID       string   `json:"cluster_id"`
	EndpointHash    string   `json:"endpoint_hash"`
	Connector       string   `json:"connector"`
	CurrentDigest   string   `json:"current_digest"`
	RequestDigest   string   `json:"request_digest"`
	PreservedSecret []string `json:"preserved_secret_keys,omitempty"`
	ValidationError int      `json:"validation_error_count"`
	ExpiresAt       int64    `json:"expires_at"`
}

type connectConfigDiff struct {
	Added               []string `json:"added"`
	Changed             []string `json:"changed"`
	Removed             []string `json:"removed"`
	PreservedSecretKeys []string `json:"preserved_secret_keys"`
	UnchangedCount      int      `json:"unchanged_count"`
}

func (s Server) handlePreviewKafkaConnectorConfig(w http.ResponseWriter, r *http.Request, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectUpdate, access.Target{Resource: name}) {
		return
	}
	var input connectConfigRequest
	if !readJSON(w, r, &input) || !validConnectConfigPreviewInput(w, input.Config) {
		return
	}
	current, err := s.connect.GetConnectorConfig(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_config_read_failed", sanitizedOperationError(err))
		return
	}
	pluginClass := strings.TrimSpace(input.Config["connector.class"])
	if pluginClass == "" {
		pluginClass = strings.TrimSpace(current["connector.class"])
	}
	definitions, err := s.connect.ValidateConfig(r.Context(), s.connectConfig(r.Context()), pluginClass, current)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_validation_failed", sanitizedOperationError(err))
		return
	}
	desired, preserved := mergeWriteOnlyConnectConfig(current, input.Config, definitions.Definitions)
	validation, err := s.connect.ValidateConfig(r.Context(), s.connectConfig(r.Context()), pluginClass, desired)
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_validation_failed", sanitizedOperationError(err))
		return
	}
	diff := buildConnectConfigDiff(current, desired, preserved)
	details := connectConfigDiffAuditDetails(diff)
	if err := s.recordConnectAudit(r, "kafka_connect.update.preview.intent", name, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record connector configuration preview intent failed")
		return
	}
	expiresAt := time.Now().UTC().Add(connectConfigPreviewTTL)
	token, err := s.signConnectConfigPreview(r, name, current, input.Config, preserved, validation.ErrorCount, expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create connector configuration preview failed")
		return
	}
	_ = s.recordConnectAudit(r, "kafka_connect.update.preview.result", name, details, true, "")
	writeJSON(w, http.StatusOK, map[string]any{
		"server_time": time.Now().UTC(), "connector": name, "diff": diff, "validation": validation,
		"confirmation": name, "preview_token": token, "expires_at": expiresAt,
		"can_apply": validation.ErrorCount == 0,
	})
}

func (s Server) applyKafkaConnectorConfigPreview(w http.ResponseWriter, r *http.Request, name string, input connectConfigRequest) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectUpdate, access.Target{Resource: name}) {
		return
	}
	if !validConnectConfigPreviewInput(w, input.Config) {
		return
	}
	claims, err := s.verifyConnectConfigPreview(r, name, input.PreviewToken, input.Config)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	if claims.ValidationError != 0 {
		writeAPIError(w, http.StatusConflict, "connect_config_validation_failed", "configuration must pass validation in a new preview")
		return
	}
	current, err := s.connect.GetConnectorConfig(r.Context(), s.connectConfig(r.Context()), name)
	if err != nil || connectConfigDigest(current) != claims.CurrentDigest {
		writeAPIError(w, http.StatusConflict, "connect_config_preview_stale", "connector configuration changed; preview again")
		return
	}
	desired := mergeClaimedConnectSecrets(current, input.Config, claims.PreservedSecret)
	details := configKeyDetails(desired)
	record, proceed := s.beginConnectMutation(w, r, "kafka_connect.update", name, input.Confirmation, details)
	if !proceed {
		return
	}
	err = s.connect.UpdateConnector(r.Context(), s.connectConfig(r.Context()), name, desired)
	s.finishConnectMutation(w, r, record, "kafka_connect.update", name, details, err)
}

func validConnectConfigPreviewInput(w http.ResponseWriter, config map[string]string) bool {
	if len(config) == 0 || len(config) > 1000 || strings.TrimSpace(config["connector.class"]) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_connector", "connector.class and a bounded complete configuration are required")
		return false
	}
	for key, value := range config {
		if strings.TrimSpace(key) == "" || len(key) > 512 || len(value) > 1<<20 {
			writeAPIError(w, http.StatusBadRequest, "invalid_connector", "configuration key or value exceeds the allowed limit")
			return false
		}
	}
	return true
}

func mergeWriteOnlyConnectConfig(current, requested map[string]string, definitions []kafkaconnect.ConfigDefinition) (map[string]string, []string) {
	sensitive := map[string]bool{}
	for _, definition := range definitions {
		if strings.EqualFold(definition.Type, "PASSWORD") {
			sensitive[definition.Name] = true
		}
	}
	desired := cloneConnectConfig(requested)
	preserved := []string{}
	for key, value := range current {
		if !sensitive[key] && !sensitiveConnectConfigKey(key) {
			continue
		}
		if strings.TrimSpace(requested[key]) == "" {
			desired[key] = value
			preserved = append(preserved, key)
		}
	}
	sort.Strings(preserved)
	return desired, preserved
}

func mergeClaimedConnectSecrets(current, requested map[string]string, preserved []string) map[string]string {
	desired := cloneConnectConfig(requested)
	for _, key := range preserved {
		if value, ok := current[key]; ok && strings.TrimSpace(requested[key]) == "" {
			desired[key] = value
		}
	}
	return desired
}

func buildConnectConfigDiff(current, desired map[string]string, preserved []string) connectConfigDiff {
	diff := connectConfigDiff{Added: []string{}, Changed: []string{}, Removed: []string{}, PreservedSecretKeys: preserved}
	for key, desiredValue := range desired {
		currentValue, exists := current[key]
		switch {
		case !exists:
			diff.Added = append(diff.Added, key)
		case currentValue != desiredValue:
			diff.Changed = append(diff.Changed, key)
		default:
			diff.UnchangedCount++
		}
	}
	for key := range current {
		if _, exists := desired[key]; !exists {
			diff.Removed = append(diff.Removed, key)
		}
	}
	sort.Strings(diff.Added)
	sort.Strings(diff.Changed)
	sort.Strings(diff.Removed)
	return diff
}

func connectConfigDiffAuditDetails(diff connectConfigDiff) map[string]any {
	return map[string]any{"added_keys": diff.Added, "changed_keys": diff.Changed, "removed_keys": diff.Removed, "preserved_secret_count": len(diff.PreservedSecretKeys)}
}

func sensitiveConnectConfigKey(key string) bool {
	key = strings.ToLower(key)
	for _, marker := range []string{"password", "passwd", "secret", "token", "credential", "jaas"} {
		if strings.Contains(key, marker) {
			return true
		}
	}
	return false
}

func cloneConnectConfig(source map[string]string) map[string]string {
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func connectConfigDigest(config map[string]string) string {
	payload, _ := json.Marshal(config)
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func (s Server) signConnectConfigPreview(r *http.Request, name string, current, requested map[string]string, preserved []string, validationErrors int, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	claims := connectConfigPreviewClaims{
		Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: active.Kafka.ID,
		EndpointHash: connectEndpointHash(active.KafkaConnectURL), Connector: name,
		CurrentDigest: connectConfigDigest(current), RequestDigest: connectConfigDigest(requested), PreservedSecret: preserved,
		ValidationError: validationErrors, ExpiresAt: expiresAt.Unix(),
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyConnectConfigPreview(r *http.Request, name, token string, requested map[string]string) (connectConfigPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || len(token) > 32768 {
		return connectConfigPreviewClaims{}, fmt.Errorf("connector configuration preview is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if payloadErr != nil || signatureErr != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return connectConfigPreviewClaims{}, fmt.Errorf("connector configuration preview is invalid")
	}
	var claims connectConfigPreviewClaims
	if json.Unmarshal(payload, &claims) != nil {
		return connectConfigPreviewClaims{}, fmt.Errorf("connector configuration preview is invalid")
	}
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != active.Kafka.ID || claims.EndpointHash != connectEndpointHash(active.KafkaConnectURL) || claims.Connector != name || time.Now().UTC().Unix() > claims.ExpiresAt {
		return connectConfigPreviewClaims{}, fmt.Errorf("connector configuration preview context changed or expired")
	}
	if claims.RequestDigest != connectConfigDigest(requested) {
		return connectConfigPreviewClaims{}, fmt.Errorf("connector configuration changed after preview")
	}
	return claims, nil
}
