package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) handleClustersRoot(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.handleListClusters(w, r)
	case http.MethodPost:
		s.handleUpsertCluster(w, r, "")
	default:
		w.Header().Set("Allow", "GET, POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleClusterPath(w http.ResponseWriter, r *http.Request) {
	parts := clusterPathParts(r.URL.Path)
	if len(parts) == 0 {
		s.handleClustersRoot(w, r)
		return
	}
	if len(parts) == 1 && parts[0] == "export" {
		s.handleExportClusters(w, r)
		return
	}
	if len(parts) == 1 && parts[0] == "import" {
		s.handleImportClusters(w, r)
		return
	}
	id := parts[0]
	if len(parts) == 2 && parts[1] == "test-connection" {
		s.handleTestCluster(w, r, id)
		return
	}
	if len(parts) == 2 && parts[1] == "select" {
		s.handleSelectCluster(w, r, id)
		return
	}
	if len(parts) == 2 && parts[1] == "tls-materials" {
		s.handleClusterTLSMaterials(w, r, id)
		return
	}
	if len(parts) == 2 && parts[1] == "kerberos-settings" {
		s.handleClusterKerberosSettings(w, r, id)
		return
	}
	if len(parts) == 2 && parts[1] == "members" {
		s.handleClusterMembers(w, r, id)
		return
	}
	if len(parts) != 1 {
		writeAPIError(w, http.StatusNotFound, "not_found", "cluster API path was not found")
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGetCluster(w, r, id)
	case http.MethodPut:
		s.handleUpsertCluster(w, r, id)
	case http.MethodDelete:
		s.handleDeleteCluster(w, r, id)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	}
}

func (s Server) handleClusterKerberosSettings(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) || !s.requireClusterCapability(w, r, id, access.CapabilityClusterReadConfig) {
		return
	}
	cluster, err := s.clusters.GetCluster(r.Context(), id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster was not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load cluster failed")
		return
	}
	response := ClusterKerberosSettingsResponse{ServerTime: time.Now().UTC()}
	if cluster.SASLMechanism == kafka.SASLMechanismGSSAPI && cluster.SecretRef != "" {
		secret, loadErr := s.clusters.GetKafkaSecret(r.Context(), cluster.SecretRef)
		if loadErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "storage_error", "load Kerberos settings failed")
			return
		}
		response.KerberosService = secret.KerberosService
		response.KerberosRealm = secret.KerberosRealm
		response.KerberosConfigRef = secret.KerberosConfigRef
		response.KerberosAuthType = secret.KerberosAuthType
		response.KerberosKeytabRef = secret.KerberosKeytabRef
		response.KerberosCCacheRef = secret.KerberosCCacheRef
	}
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleClusterTLSMaterials(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) || !s.requireClusterCapability(w, r, id, access.CapabilityClusterReadConfig) {
		return
	}
	materials, err := s.clusters.GetClusterTLSMaterials(r.Context(), id)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load TLS material references failed")
		return
	}
	writeJSON(w, http.StatusOK, ClusterTLSMaterialsResponse{ServerTime: time.Now().UTC(), CARef: materials.CARef, ClientCertRef: materials.ClientCertRef, ClientKeyRef: materials.ClientKeyRef})
}

func (s Server) handleListClusters(w http.ResponseWriter, r *http.Request) {
	if !s.requireClusterStore(w) {
		return
	}
	clusters, err := s.clusters.ListClusters(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "list clusters failed")
		return
	}
	principal := s.currentPrincipal(r)
	visible := clusters[:0]
	for _, cluster := range clusters {
		available, accessErr := s.clusterAvailableToPrincipal(r.Context(), principal, cluster.ID)
		if accessErr != nil {
			writeAPIError(w, http.StatusInternalServerError, "cluster_access_failed", "cluster availability could not be evaluated")
			return
		}
		if available {
			visible = append(visible, cluster)
		}
	}
	clusters = visible
	activeID := s.activeCluster(r.Context()).Kafka.ID
	rows := clusterRows(clusters, activeID)
	if snapshots, ok := s.clusters.(interface {
		GetClusterCapabilitySnapshot(context.Context, string) (storage.ClusterCapabilitySnapshot, error)
	}); ok {
		now := time.Now().UTC()
		for i := range rows {
			if snapshot, snapshotErr := snapshots.GetClusterCapabilitySnapshot(r.Context(), rows[i].ID); snapshotErr == nil {
				applyClusterCapability(&rows[i], snapshot, now)
			}
		}
	}
	writeJSON(w, http.StatusOK, ClusterListResponse{ServerTime: time.Now().UTC(), Clusters: rows, Total: len(rows), SupportedKafkaVersions: kafka.SupportedKafkaVersions()})
}

func (s Server) handleGetCluster(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireClusterStore(w) {
		return
	}
	cluster, ok := s.loadStoredCluster(w, r, id)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, ClusterResponse{ServerTime: time.Now().UTC(), Cluster: clusterRow(cluster, s.activeCluster(r.Context()).Kafka.ID)})
}

func (s Server) handleUpsertCluster(w http.ResponseWriter, r *http.Request, pathID string) {
	if !s.requireClusterStore(w) {
		return
	}
	capability := access.CapabilityClusterCreate
	operation := "cluster.create"
	if pathID != "" {
		capability = access.CapabilityClusterUpdate
		operation = "cluster.update"
	}
	var request ClusterRequest
	if !readJSON(w, r, &request) {
		_ = s.recordClusterAudit(r, operation, pathID, "", clusterAuditDetails{ID: pathID}, false, "invalid request body")
		return
	}
	if pathID != "" {
		request.ID = pathID
	}
	if !s.requireClusterCapability(w, r, request.ID, capability) {
		return
	}
	if _, err := kafka.ParseRequiredKafkaVersion(request.KafkaVersion); err != nil {
		writeAPIError(w, http.StatusBadRequest, "kafka_version_required", err.Error())
		_ = s.recordClusterAudit(r, operation, request.ID, request.Name, clusterAuditRequest(request), false, err.Error())
		return
	}
	if err := normalizeClusterRequestSASL(&request); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_sasl_mechanism", err.Error())
		_ = s.recordClusterAudit(r, operation, request.ID, request.Name, clusterAuditRequest(request), false, err.Error())
		return
	}
	existing, err := s.clusters.GetCluster(r.Context(), request.ID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load existing cluster failed")
		_ = s.recordClusterAudit(r, operation, request.ID, request.Name, clusterAuditRequest(request), false, "load existing cluster failed")
		return
	}
	cluster := clusterFromRequest(request, existing)
	if cluster.ID == s.activeCluster(r.Context()).Kafka.ID && !cluster.Enabled {
		writeAPIError(w, http.StatusConflict, "active_cluster_conflict", "activate another cluster before disabling the active cluster")
		return
	}
	if s.clusterMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited cluster storage is unavailable")
		return
	}
	existingMaterials := storage.ClusterTLSMaterials{}
	if existing.ID != "" {
		existingMaterials, err = s.clusters.GetClusterTLSMaterials(r.Context(), existing.ID)
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "storage_error", "load existing TLS materials failed")
			return
		}
	}
	materials, err := s.clusterConfigurationTLSMaterials(request, existingMaterials)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_tls_materials", "selected TLS materials are invalid")
		_ = s.recordClusterAudit(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), false, "selected TLS materials are invalid")
		return
	}
	credentials, candidateSecret, err := s.clusterSASLCredentials(r.Context(), request, existing, cluster)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_sasl_credentials", err.Error())
		_ = s.recordClusterAudit(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), false, "SASL credentials are invalid")
		return
	}
	if cluster.Enabled && (credentials != nil || clusterConnectionConfigurationChanged(existing, cluster, materials, existingMaterials)) {
		if s.kafka == nil {
			writeAPIError(w, http.StatusServiceUnavailable, "kafka_unavailable", "Kafka connection test is unavailable")
			return
		}
		cfg := kafka.ConfigFromStoredCluster(cluster, s.requestLimit)
		cfg.TLSCARef = materials.CARef
		cfg.TLSClientCertRef = materials.ClientCertRef
		cfg.TLSClientKeyRef = materials.ClientKeyRef
		cfg.TLSRefsOverride = true
		var testErr error
		if credentials != nil {
			_, testErr = s.kafka.TestConnectionWithSecret(r.Context(), cfg, candidateSecret)
		} else {
			_, testErr = s.kafka.TestConnection(r.Context(), cfg)
		}
		if testErr != nil {
			message := candidateConnectionFailureMessage(cluster)
			writeAPIError(w, http.StatusUnprocessableEntity, "cluster_connection_failed", message)
			_ = s.recordClusterAudit(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), false, "candidate connection test failed")
			return
		}
	}
	event := s.clusterAuditEvent(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), true, "")
	if err := s.clusterMutations.SaveClusterConfigurationWithAudit(r.Context(), cluster, materials, credentials, event); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "save cluster with audit failed")
		_ = s.recordClusterAudit(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), false, err.Error())
		return
	}
	if existing.Enabled && !cluster.Enabled {
		s.watchers.CancelCluster(cluster.ID)
	}
	stored, err := s.clusters.GetCluster(r.Context(), cluster.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load saved cluster failed")
		_ = s.recordClusterAudit(r, operation, cluster.ID, cluster.Name, clusterAuditRequest(request), false, "load saved cluster failed")
		return
	}
	writeJSON(w, http.StatusOK, ClusterResponse{ServerTime: time.Now().UTC(), Cluster: clusterRow(stored, s.activeCluster(r.Context()).Kafka.ID)})
}

func candidateConnectionFailureMessage(candidate storage.Cluster) string {
	if candidate.TLSEnabled {
		return "TLS connection test failed. The brokers may use PLAINTEXT; also check server name/SNI, minimum TLS version, CA and client certificate settings. Previous configuration was not changed."
	}
	if candidate.SASLMechanism != "" {
		return "Kafka authentication test failed. Check the SASL mechanism and credentials. Previous configuration was not changed."
	}
	return "Connection test failed. Previous configuration was not changed. Check the broker addresses and connection settings."
}

func (s Server) clusterConfigurationTLSMaterials(request ClusterRequest, existing storage.ClusterTLSMaterials) (storage.ClusterTLSMaterials, error) {
	materials := existing
	if request.TLSMaterials != nil {
		materials = storage.ClusterTLSMaterials{
			CARef:         request.TLSMaterials.CARef,
			ClientCertRef: request.TLSMaterials.ClientCertRef,
			ClientKeyRef:  request.TLSMaterials.ClientKeyRef,
		}
	}
	if !request.TLSEnabled {
		materials = storage.ClusterTLSMaterials{}
	}
	if (materials.CARef != "" || materials.ClientCertRef != "" || materials.ClientKeyRef != "") && s.tlsMaterials == nil {
		return storage.ClusterTLSMaterials{}, fmt.Errorf("certificate storage is unavailable")
	}
	if s.tlsMaterials != nil {
		if err := s.tlsMaterials.ValidateTLSMaterials(materials.CARef, materials.ClientCertRef, materials.ClientKeyRef); err != nil {
			return storage.ClusterTLSMaterials{}, err
		}
	}
	return materials, nil
}

func clusterConnectionConfigurationChanged(existing, candidate storage.Cluster, candidateTLS, existingTLS storage.ClusterTLSMaterials) bool {
	return existing.ID == "" ||
		existing.BootstrapServers != candidate.BootstrapServers ||
		existing.TLSEnabled != candidate.TLSEnabled ||
		existing.TLSServerName != candidate.TLSServerName ||
		existing.TLSMinVersion != candidate.TLSMinVersion ||
		existing.SASLMechanism != candidate.SASLMechanism ||
		existing.KafkaVersion != candidate.KafkaVersion ||
		existing.ClientID != candidate.ClientID || existing.RackID != candidate.RackID ||
		existing.MetadataRefresh != candidate.MetadataRefresh || existing.MetadataRetryMax != candidate.MetadataRetryMax || existing.MetadataBackoff != candidate.MetadataBackoff ||
		existing.DialTimeout != candidate.DialTimeout || existing.ReadTimeout != candidate.ReadTimeout || existing.WriteTimeout != candidate.WriteTimeout ||
		existing.ProduceRequiredAcks != candidate.ProduceRequiredAcks || existing.ProduceIdempotence != candidate.ProduceIdempotence ||
		existing.ProduceRetryMax != candidate.ProduceRetryMax || existing.ProduceRetryBackoff != candidate.ProduceRetryBackoff ||
		existing.ProduceCompression != candidate.ProduceCompression || existing.ProducePartitioner != candidate.ProducePartitioner ||
		existing.ProduceMaxRecordBytes != candidate.ProduceMaxRecordBytes || existing.ProduceMaxRequestBytes != candidate.ProduceMaxRequestBytes ||
		existing.Enabled != candidate.Enabled ||
		existingTLS != candidateTLS
}

func (s Server) handleDeleteCluster(w http.ResponseWriter, r *http.Request, id string) {
	if !s.requireClusterStore(w) {
		return
	}
	if !s.requireClusterCapability(w, r, id, access.CapabilityClusterDelete) {
		return
	}
	if id == s.activeCluster(r.Context()).Kafka.ID {
		writeAPIError(w, http.StatusConflict, "active_cluster_conflict", "activate another cluster before deleting the active cluster")
		return
	}
	existing, err := s.clusters.GetCluster(r.Context(), id)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load cluster failed")
		_ = s.recordClusterAudit(r, "cluster.delete", id, "", clusterAuditDetails{ID: id}, false, "load cluster failed")
		return
	}
	if s.clusterMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited cluster storage is unavailable")
		return
	}
	event := s.clusterAuditEvent(r, "cluster.delete", id, existing.Name, clusterAuditDetails{ID: id, Name: existing.Name}, true, "")
	if err := s.clusterMutations.DeleteClusterWithAudit(r.Context(), id, event); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster was not found")
			_ = s.recordClusterAudit(r, "cluster.delete", id, "", clusterAuditDetails{ID: id}, false, "cluster was not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "delete cluster failed")
		_ = s.recordClusterAudit(r, "cluster.delete", id, existing.Name, clusterAuditDetails{ID: id}, false, "delete cluster failed")
		return
	}
	s.watchers.CancelCluster(id)
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) handleSelectCluster(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) {
		return
	}
	cluster, ok := s.loadStoredCluster(w, r, id)
	if !ok {
		return
	}
	if !cluster.Enabled {
		writeAPIError(w, http.StatusConflict, "cluster_disabled", "disabled cluster cannot be selected")
		return
	}
	if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
		writeAPIError(w, http.StatusConflict, "kafka_version_required", "set an explicit Kafka version before selecting this cluster")
		return
	}
	if s.sessionClusters == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "session_cluster_storage_unavailable", "session cluster storage is unavailable")
		return
	}
	principal := s.currentPrincipal(r)
	available, err := s.clusterAvailableToPrincipal(r.Context(), principal, cluster.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "cluster_access_failed", "cluster availability could not be evaluated")
		return
	}
	if !available {
		writeAPIError(w, http.StatusForbidden, "cluster_not_assigned", "cluster is not assigned to this principal")
		return
	}
	event := s.clusterAuditEvent(r, "cluster.select", cluster.ID, cluster.Name, clusterAuditDetails{ID: cluster.ID, Name: cluster.Name}, true, "")
	if err := s.sessionClusters.SelectSessionClusterWithAudit(r.Context(), clusterSelectionSessionID(principal), cluster.ID, event); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster was not found")
			return
		}
		if errors.Is(err, storage.ErrClusterDisabled) {
			writeAPIError(w, http.StatusConflict, "cluster_disabled", "disabled cluster cannot be selected")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "select cluster with audit failed")
		return
	}
	s.watchers.CancelSession(clusterSelectionSessionID(principal))
	writeJSON(w, http.StatusOK, ClusterResponse{ServerTime: time.Now().UTC(), Cluster: clusterRow(cluster, cluster.ID)})
}

func (s Server) handleTestCluster(w http.ResponseWriter, r *http.Request, id string) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) {
		return
	}
	if s.kafka == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "kafka_unavailable", "kafka metadata service is not configured")
		return
	}
	cluster, ok := s.loadStoredCluster(w, r, id)
	if !ok {
		return
	}
	if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
		writeAPIError(w, http.StatusConflict, "kafka_version_required", "set an explicit Kafka version before testing this cluster")
		return
	}
	cfg := kafka.ConfigFromStoredCluster(cluster, s.requestLimit)
	info, err := s.kafka.TestConnection(r.Context(), cfg)
	response := ClusterTestResponse{ServerTime: time.Now().UTC()}
	if err != nil {
		response.ErrorMessage = err.Error()
		writeJSON(w, http.StatusOK, response)
		return
	}
	if len(info.Brokers) > 0 {
		s.storeBrokerTopology(r.Context(), cfg.ID, info.Brokers)
	}
	response.Success = true
	response.Overview = metricsFromClusterInfo(cfg, info)
	writeJSON(w, http.StatusOK, response)
}

func (s Server) handleExportClusters(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) {
		return
	}
	clusters, err := s.clusters.ExportClusterSettings(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "export clusters failed")
		_ = s.recordClusterAudit(r, "cluster.export", "", "", clusterAuditDetails{}, false, "export clusters failed")
		return
	}
	rows := exportRows(clusters)
	if len(rows) == 0 {
		if !s.requireClusterCapability(w, r, "", access.CapabilityClusterReadConfig) {
			return
		}
	}
	for _, cluster := range rows {
		if !s.requireClusterCapability(w, r, cluster.ID, access.CapabilityClusterReadConfig) {
			return
		}
	}
	if err := s.recordClusterAudit(r, "cluster.export", "", "", clusterAuditDetails{Count: len(rows)}, true, ""); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "audit cluster export failed")
		return
	}
	writeJSON(w, http.StatusOK, ClusterExportResponse{ServerTime: time.Now().UTC(), Clusters: rows, Total: len(rows)})
}

func (s Server) handleImportClusters(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if !s.requireClusterStore(w) {
		return
	}
	var request ClusterImportRequest
	if !readJSON(w, r, &request) {
		_ = s.recordClusterAudit(r, "cluster.import", "", "", clusterAuditDetails{}, false, "invalid request body")
		return
	}
	for _, cluster := range request.Clusters {
		if !s.requireClusterCapability(w, r, cluster.ID, access.CapabilityClusterImport) {
			return
		}
	}
	clusters := make([]storage.ClusterExport, 0, len(request.Clusters))
	for index := range request.Clusters {
		cluster := &request.Clusters[index]
		if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
			message := fmt.Sprintf("cluster at index %d: %v", index, err)
			writeAPIError(w, http.StatusBadRequest, "kafka_version_required", message)
			_ = s.recordClusterAudit(r, "cluster.import", "", "", clusterAuditDetails{Count: len(request.Clusters)}, false, message)
			return
		}
		if err := normalizeClusterRequestSASL(cluster); err != nil {
			message := fmt.Sprintf("cluster at index %d: %v", index, err)
			writeAPIError(w, http.StatusBadRequest, "invalid_sasl_mechanism", message)
			_ = s.recordClusterAudit(r, "cluster.import", "", "", clusterAuditDetails{Count: len(request.Clusters)}, false, message)
			return
		}
		clusters = append(clusters, exportFromRequest(*cluster))
	}
	if s.clusterMutations == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "audited_storage_unavailable", "audited cluster storage is unavailable")
		return
	}
	event := s.clusterAuditEvent(r, "cluster.import", "", "", clusterAuditDetails{Count: len(clusters)}, true, "")
	if err := s.clusterMutations.ImportClusterSettingsWithAudit(r.Context(), clusters, event); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audited_mutation_failed", "import clusters with audit failed")
		_ = s.recordClusterAudit(r, "cluster.import", "", "", clusterAuditDetails{Count: len(clusters)}, false, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ClusterImportResponse{ServerTime: time.Now().UTC(), Imported: len(clusters)})
}

func (s Server) requireClusterStore(w http.ResponseWriter) bool {
	if s.clusters != nil {
		return true
	}
	writeAPIError(w, http.StatusServiceUnavailable, "storage_unavailable", "cluster storage is not configured")
	return false
}

func (s Server) loadStoredCluster(w http.ResponseWriter, r *http.Request, id string) (storage.Cluster, bool) {
	cluster, err := s.clusters.GetCluster(r.Context(), id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "cluster was not found")
			return storage.Cluster{}, false
		}
		writeAPIError(w, http.StatusInternalServerError, "storage_error", "load cluster failed")
		return storage.Cluster{}, false
	}
	available, err := s.clusterAvailableToPrincipal(r.Context(), s.currentPrincipal(r), cluster.ID)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "cluster_access_failed", "cluster availability could not be evaluated")
		return storage.Cluster{}, false
	}
	if !available {
		writeAPIError(w, http.StatusNotFound, "not_found", "cluster was not found")
		return storage.Cluster{}, false
	}
	return cluster, true
}

func clusterPathParts(path string) []string {
	path = strings.TrimPrefix(path, "/api/v1/clusters")
	path = strings.Trim(path, "/")
	if path == "" {
		return nil
	}
	return strings.Split(path, "/")
}
