package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type connectPluginRemoveClaims struct {
	Subject      string `json:"sub"`
	ClusterID    string `json:"cluster_id"`
	EndpointHash string `json:"endpoint_hash"`
	Owner        string `json:"owner"`
	Plugin       string `json:"plugin"`
	Version      string `json:"version"`
	BeforeDigest string `json:"before_digest"`
	ExpiresAt    int64  `json:"expires_at"`
}

func (s Server) handlePreviewKafkaConnectPluginRemove(w http.ResponseWriter, r *http.Request, owner, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectRemovePlugin, access.Target{}) {
		return
	}
	var input connectPluginInstallRequest
	if !readJSON(w, r, &input) {
		return
	}
	component, ok := s.findInstalledConnectComponent(r.Context(), owner, name, input.Version)
	if !ok {
		writeAPIError(w, http.StatusNotFound, "connect_plugin_not_installed", "the selected managed plugin version is not installed")
		return
	}
	before, err := s.connect.ListPlugins(r.Context(), s.connectConfig(r.Context()))
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_plugins_failed", sanitizedOperationError(err))
		return
	}
	coordinate := component.Owner + "/" + component.Name + ":" + component.Version
	expiresAt := time.Now().UTC().Add(connectPluginPreviewTTL)
	token, err := s.signConnectPluginRemovePreview(r, component, pluginDigest(before), expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create plugin removal preview failed")
		return
	}
	details := pluginInstallAuditDetails(component.Owner, component.Name, component.Version, len(before))
	if err := s.recordConnectAudit(r, "kafka_connect.plugin.remove.preview.intent", coordinate, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record plugin removal preview failed")
		return
	}
	_ = s.recordConnectAudit(r, "kafka_connect.plugin.remove.preview.result", coordinate, details, true, "")
	writeJSON(w, http.StatusOK, map[string]any{
		"server_time": time.Now().UTC(), "owner": component.Owner, "plugin": component.Name,
		"version": component.Version, "coordinate": coordinate, "confirmation": "REMOVE PLUGIN " + coordinate,
		"preview_token": token, "expires_at": expiresAt, "restart_required": true,
		"verification": "managed_manifest_absent_and_worker_healthy_after_restart",
	})
}

func (s Server) handleApplyKafkaConnectPluginRemove(w http.ResponseWriter, r *http.Request, owner, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectRemovePlugin, access.Target{}) {
		return
	}
	var input connectPluginInstallRequest
	if !readJSON(w, r, &input) {
		return
	}
	claims, err := s.verifyConnectPluginRemovePreview(r, owner, name, input.PreviewToken, input.Version)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	before, err := s.connect.ListPlugins(r.Context(), s.connectConfig(r.Context()))
	if err != nil || pluginDigest(before) != claims.BeforeDigest {
		writeAPIError(w, http.StatusConflict, "connect_plugin_preview_stale", "installed plugin list changed; preview again")
		return
	}
	coordinate := owner + "/" + name + ":" + input.Version
	details := pluginInstallAuditDetails(owner, name, input.Version, len(before))
	record, proceed := s.beginConnectMutationWithConfirmation(w, r, "kafka_connect.plugin.remove", coordinate, "REMOVE PLUGIN "+coordinate, input.Confirmation, details)
	if !proceed {
		return
	}
	request := r.Clone(context.WithoutCancel(r.Context()))
	go s.runConnectPluginRemove(request, record, connectinstaller.Component{Owner: owner, Name: name, Version: input.Version}, details)
	writeJSON(w, http.StatusAccepted, map[string]any{"success": true, "created": true, "operation_id": record.ID, "status": storage.OperationRunning})
}

func (s Server) findInstalledConnectComponent(ctx context.Context, owner, name, version string) (connectinstaller.Component, bool) {
	for _, component := range s.installedConnectComponents(ctx) {
		if strings.EqualFold(component.Owner, owner) && strings.EqualFold(component.Name, name) && (version == "" || component.Version == version) {
			return component, true
		}
	}
	return connectinstaller.Component{}, false
}

func (s Server) runConnectPluginRemove(r *http.Request, record storage.OperationRecord, component connectinstaller.Component, details map[string]any) {
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Minute)
	defer cancel()
	active := s.activeCluster(ctx)
	coordinate := component.Owner + "/" + component.Name + ":" + component.Version
	_, err := s.connectPluginInstaller.Remove(ctx, active.KafkaConnectURL, coordinate)
	if err == nil && !s.waitForConnectPluginRemoval(ctx, component) {
		err = connectOutcomeUnknownError{message: "plugin files were removed but the restarted worker did not confirm a healthy reconciled state"}
	}
	s.completeAsyncConnectMutation(r, record, "kafka_connect.plugin.remove", coordinate, details, err)
}

func (s Server) waitForConnectPluginRemoval(ctx context.Context, removed connectinstaller.Component) bool {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		components, componentErr := s.connectPluginInstaller.List(ctx, s.activeCluster(ctx).KafkaConnectURL)
		_, connectErr := s.connect.ListPlugins(ctx, s.connectConfig(ctx))
		present := false
		for _, component := range components {
			present = present || strings.EqualFold(component.Owner, removed.Owner) && strings.EqualFold(component.Name, removed.Name) && component.Version == removed.Version
		}
		if componentErr == nil && connectErr == nil && !present {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func (s Server) signConnectPluginRemovePreview(r *http.Request, component connectinstaller.Component, beforeDigest string, expiresAt time.Time) (string, error) {
	principal, active := s.currentPrincipal(r), s.activeCluster(r.Context())
	claims := connectPluginRemoveClaims{Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: active.Kafka.ID, EndpointHash: connectEndpointHash(active.KafkaConnectURL), Owner: component.Owner, Plugin: component.Name, Version: component.Version, BeforeDigest: beforeDigest, ExpiresAt: expiresAt.Unix()}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyConnectPluginRemovePreview(r *http.Request, owner, name, token, version string) (connectPluginRemoveClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || len(token) > 16384 {
		return connectPluginRemoveClaims{}, fmt.Errorf("plugin removal preview is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if payloadErr != nil || signatureErr != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return connectPluginRemoveClaims{}, fmt.Errorf("plugin removal preview is invalid")
	}
	var claims connectPluginRemoveClaims
	if json.Unmarshal(payload, &claims) != nil {
		return connectPluginRemoveClaims{}, fmt.Errorf("plugin removal preview is invalid")
	}
	principal, active := s.currentPrincipal(r), s.activeCluster(r.Context())
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != active.Kafka.ID || claims.EndpointHash != connectEndpointHash(active.KafkaConnectURL) || claims.Owner != owner || claims.Plugin != name || claims.Version != version || time.Now().UTC().Unix() > claims.ExpiresAt {
		return connectPluginRemoveClaims{}, fmt.Errorf("plugin removal preview context changed or expired")
	}
	return claims, nil
}
