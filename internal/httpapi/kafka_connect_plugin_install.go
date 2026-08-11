package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/connectinstaller"
	"github.com/RootShell-coder/kafka-menu/internal/kafkaconnect"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const connectPluginPreviewTTL = 5 * time.Minute

var connectPluginCoordinatePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,120}/[A-Za-z0-9_.-]{1,160}:[A-Za-z0-9_.+-]{1,80}$`)

type connectPluginInstallRequest struct {
	Version      string `json:"version"`
	PreviewToken string `json:"preview_token,omitempty"`
	Confirmation string `json:"confirmation,omitempty"`
}

type connectPluginPreviewClaims struct {
	Subject      string `json:"sub"`
	ClusterID    string `json:"cluster_id"`
	EndpointHash string `json:"endpoint_hash"`
	Owner        string `json:"owner"`
	Plugin       string `json:"plugin"`
	Version      string `json:"version"`
	BeforeDigest string `json:"before_digest"`
	StageID      string `json:"stage_id"`
	ArchiveSHA   string `json:"archive_sha256"`
	ExpiresAt    int64  `json:"expires_at"`
}

func (s Server) handlePreviewKafkaConnectPluginInstall(w http.ResponseWriter, r *http.Request, owner, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectInstallPlugin, access.Target{}) {
		return
	}
	version := strings.TrimSpace(r.URL.Query().Get("version"))
	connectURL := s.activeCluster(r.Context()).KafkaConnectURL
	if s.connectPluginInstaller == nil || s.connectPluginInstaller.Available(r.Context(), connectURL) != nil {
		writeAPIError(w, http.StatusConflict, "connect_plugin_installer_unavailable", "selected Kafka Connect deployment does not expose the managed plugin installer")
		return
	}
	staged, err := s.connectPluginInstaller.Stage(r.Context(), connectURL, connectinstaller.Component{Owner: owner, Name: name, Version: version}, http.MaxBytesReader(w, r.Body, 512<<20))
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_plugin_archive", "uploaded ZIP is not a valid bounded Kafka Connect plugin archive")
		return
	}
	if staged.Owner != owner || staged.Name != name || staged.Version != version {
		writeAPIError(w, http.StatusConflict, "plugin_archive_mismatch", "uploaded ZIP manifest does not match the selected plugin and version")
		return
	}
	plugin, coordinate, ok := resolveManagedInstall(w, owner, name, version)
	if !ok {
		return
	}
	before, err := s.connect.ListPlugins(r.Context(), s.connectConfig(r.Context()))
	if err != nil {
		writeAPIError(w, http.StatusBadGateway, "connect_plugins_failed", sanitizedOperationError(err))
		return
	}
	confirmation := "INSTALL PLUGIN " + coordinate
	expiresAt := time.Now().UTC().Add(connectPluginPreviewTTL)
	token, err := s.signConnectPluginPreview(r, staged, pluginDigest(before), expiresAt)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "preview_token_failed", "create plugin installation preview failed")
		return
	}
	details := pluginInstallAuditDetails(owner, name, version, len(before))
	if err := s.recordConnectAudit(r, "kafka_connect.plugin.install.preview.intent", coordinate, details, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record plugin installation preview failed")
		return
	}
	_ = s.recordConnectAudit(r, "kafka_connect.plugin.install.preview.result", coordinate, details, true, "")
	writeJSON(w, http.StatusOK, map[string]any{
		"server_time": time.Now().UTC(), "plugin": plugin, "version": version, "coordinate": coordinate,
		"archive_size_bytes": staged.SizeBytes,
		"endpoint_id":        s.activeCluster(r.Context()).ConnectEndpoint.ID, "installed_plugin_count": len(before),
		"confirmation": confirmation, "preview_token": token, "expires_at": expiresAt,
		"restart_required": true, "verification": "worker_plugin_list_after_restart",
	})
}

func (s Server) handleApplyKafkaConnectPluginInstall(w http.ResponseWriter, r *http.Request, owner, name string) {
	if !s.requireMutationAudit(w) || !s.requireKafkaTargetAccess(w, r, access.CapabilityKafkaConnectInstallPlugin, access.Target{}) {
		return
	}
	var input connectPluginInstallRequest
	if !readJSON(w, r, &input) {
		return
	}
	if s.connectPluginInstaller == nil {
		writeAPIError(w, http.StatusConflict, "connect_plugin_installer_unavailable", "selected Kafka Connect deployment does not expose the managed plugin installer")
		return
	}
	claims, err := s.verifyConnectPluginPreview(r, owner, name, input.PreviewToken, input.Version)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_preview_token", err.Error())
		return
	}
	coordinate := owner + "/" + name + ":" + input.Version
	confirmation := "INSTALL PLUGIN " + coordinate
	before, err := s.connect.ListPlugins(r.Context(), s.connectConfig(r.Context()))
	if err != nil || pluginDigest(before) != claims.BeforeDigest {
		writeAPIError(w, http.StatusConflict, "connect_plugin_preview_stale", "installed plugin list changed; preview again")
		return
	}
	details := pluginInstallAuditDetails(owner, name, input.Version, len(before))
	record, proceed := s.beginConnectMutationWithConfirmation(w, r, "kafka_connect.plugin.install", coordinate, confirmation, input.Confirmation, details)
	if !proceed {
		return
	}
	request := r.Clone(context.WithoutCancel(r.Context()))
	staged := connectinstaller.StagedArchive{StageID: claims.StageID, SHA256: claims.ArchiveSHA, Owner: owner, Name: name, Version: input.Version}
	go s.runConnectPluginInstall(request, record, coordinate, staged, details)
	writeJSON(w, http.StatusAccepted, map[string]any{"success": true, "created": true, "operation_id": record.ID, "status": storage.OperationRunning})
}

func resolveManagedInstall(w http.ResponseWriter, owner, name, requestedVersion string) (kafkaConnectManagedPlugin, string, bool) {
	requestedVersion = strings.TrimSpace(requestedVersion)
	coordinate := owner + "/" + name + ":" + requestedVersion
	if requestedVersion == "" || !connectPluginCoordinatePattern.MatchString(coordinate) {
		writeAPIError(w, http.StatusBadRequest, "invalid_plugin_version", "a managed plugin owner, name and version are required")
		return kafkaConnectManagedPlugin{}, "", false
	}
	plugin := kafkaConnectManagedPlugin{Owner: owner, Name: name, Version: requestedVersion, Title: name, InstallCoordinate: coordinate}
	return plugin, coordinate, true
}

func (s Server) runConnectPluginInstall(r *http.Request, record storage.OperationRecord, coordinate string, staged connectinstaller.StagedArchive, details map[string]any) {
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Minute)
	defer cancel()
	active := s.activeCluster(ctx)
	_, err := s.connectPluginInstaller.Install(ctx, active.KafkaConnectURL, staged)
	if err == nil && !s.waitForConnectPluginInstall(ctx, connectinstaller.Component{Owner: staged.Owner, Name: staged.Name, Version: staged.Version}) {
		err = connectOutcomeUnknownError{message: "plugin files were installed but the restarted worker did not confirm the managed component and a healthy plugin list"}
	}
	s.completeAsyncConnectMutation(r, record, "kafka_connect.plugin.install", coordinate, details, err)
}

func (s Server) waitForConnectPluginInstall(ctx context.Context, installed connectinstaller.Component) bool {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		components, componentErr := s.connectPluginInstaller.List(ctx, s.activeCluster(ctx).KafkaConnectURL)
		_, connectErr := s.connect.ListPlugins(ctx, s.connectConfig(ctx))
		present := false
		for _, component := range components {
			present = present || strings.EqualFold(component.Owner, installed.Owner) && strings.EqualFold(component.Name, installed.Name) && component.Version == installed.Version
		}
		if componentErr == nil && connectErr == nil && present {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
		}
	}
}

func (s Server) completeAsyncConnectMutation(r *http.Request, record storage.OperationRecord, operation, name string, details any, operationErr error) {
	status := storage.OperationSucceeded
	errorMessage := ""
	var outcomeUnknown connectOutcomeUnknownError
	if errors.As(operationErr, &outcomeUnknown) {
		status = storage.OperationOutcomeUnknown
		errorMessage = sanitizedOperationError(operationErr)
	} else if operationErr != nil {
		status = storage.OperationFailed
		errorMessage = sanitizedOperationError(operationErr)
	}
	resultJSON, _ := json.Marshal(map[string]any{"success": operationErr == nil, "audit_pending": true})
	updated, err := s.operations.UpdateOperation(r.Context(), record.ID, status, string(resultJSON), errorMessage)
	if err != nil {
		return
	}
	if s.recordConnectAudit(r, operation+".result", name, details, operationErr == nil, errorMessage) != nil {
		return
	}
	resultJSON, _ = json.Marshal(map[string]any{"success": operationErr == nil, "audit_pending": false})
	_, _ = s.operations.UpdateOperation(r.Context(), updated.ID, status, string(resultJSON), errorMessage)
}

func pluginDigest(plugins []kafkaconnect.Plugin) string {
	rows := make([]string, 0, len(plugins))
	for _, plugin := range plugins {
		rows = append(rows, plugin.Class+"\x00"+plugin.Type+"\x00"+plugin.Version)
	}
	sort.Strings(rows)
	digest := sha256.Sum256([]byte(strings.Join(rows, "\n")))
	return hex.EncodeToString(digest[:])
}

func pluginInstallAuditDetails(owner, name, version string, installedCount int) map[string]any {
	return map[string]any{"owner": owner, "plugin": name, "version": version, "installed_plugin_count": installedCount}
}

func (s Server) signConnectPluginPreview(r *http.Request, staged connectinstaller.StagedArchive, beforeDigest string, expiresAt time.Time) (string, error) {
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	claims := connectPluginPreviewClaims{
		Subject: fmt.Sprintf("%s/%s", principal.Source, principal.ID), ClusterID: active.Kafka.ID,
		EndpointHash: connectEndpointHash(active.KafkaConnectURL), Owner: staged.Owner, Plugin: staged.Name, Version: staged.Version,
		BeforeDigest: beforeDigest, StageID: staged.StageID, ArchiveSHA: staged.SHA256, ExpiresAt: expiresAt.Unix(),
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (s Server) verifyConnectPluginPreview(r *http.Request, owner, name, token, version string) (connectPluginPreviewClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || len(token) > 16384 {
		return connectPluginPreviewClaims{}, fmt.Errorf("plugin installation preview is invalid")
	}
	payload, payloadErr := base64.RawURLEncoding.DecodeString(parts[0])
	signature, signatureErr := base64.RawURLEncoding.DecodeString(parts[1])
	mac := hmac.New(sha256.New, s.csrfSecret)
	_, _ = mac.Write(payload)
	if payloadErr != nil || signatureErr != nil || !hmac.Equal(signature, mac.Sum(nil)) {
		return connectPluginPreviewClaims{}, fmt.Errorf("plugin installation preview is invalid")
	}
	var claims connectPluginPreviewClaims
	if json.Unmarshal(payload, &claims) != nil {
		return connectPluginPreviewClaims{}, fmt.Errorf("plugin installation preview is invalid")
	}
	principal := s.currentPrincipal(r)
	active := s.activeCluster(r.Context())
	if claims.Subject != fmt.Sprintf("%s/%s", principal.Source, principal.ID) || claims.ClusterID != active.Kafka.ID || claims.EndpointHash != connectEndpointHash(active.KafkaConnectURL) || claims.Owner != owner || claims.Plugin != name || claims.Version != version || time.Now().UTC().Unix() > claims.ExpiresAt {
		return connectPluginPreviewClaims{}, fmt.Errorf("plugin installation preview context changed or expired")
	}
	return claims, nil
}
