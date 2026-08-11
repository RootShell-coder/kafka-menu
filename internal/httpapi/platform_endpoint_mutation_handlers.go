package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) createPlatformEndpoint(w http.ResponseWriter, r *http.Request) {
	var request platformEndpointRequest
	if !readJSON(w, r, &request) {
		return
	}
	active := s.activeCluster(r.Context())
	if !s.requireClusterCapability(w, r, active.Kafka.ID, access.CapabilityClusterUpdate) {
		return
	}
	endpoint, credential, err := request.endpoint("", active.Kafka.ID)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_platform_endpoint", err.Error())
		return
	}
	if credential != nil && !s.requireKafkaTargetAccess(w, r, access.CapabilitySecretCreate, access.Target{}) {
		return
	}
	event := s.platformEndpointAuditEvent(r, "platform.endpoint.create", endpoint, credential != nil, request.ClearCredential)
	if err := s.platformEndpoints.SavePlatformEndpointWithAudit(r.Context(), endpoint, credential, false, event); err != nil {
		writeAPIError(w, http.StatusConflict, "platform_endpoint_create_failed", "platform endpoint could not be created")
		return
	}
	writeJSON(w, http.StatusCreated, platformEndpointResponse(endpoint, false))
}

func (s Server) updatePlatformEndpoint(w http.ResponseWriter, r *http.Request, existing storage.PlatformEndpoint) {
	active := s.activeCluster(r.Context())
	if !s.requireClusterCapability(w, r, active.Kafka.ID, access.CapabilityClusterUpdate) {
		return
	}
	var request platformEndpointRequest
	if !readJSON(w, r, &request) {
		return
	}
	if request.URL == "" {
		request.URL = existing.URL
	}
	if request.TaskLogURLTemplate == nil {
		preserved := existing.TaskLogURLTemplate
		request.TaskLogURLTemplate = &preserved
	}
	endpoint, credential, err := request.endpoint(existing.ID, active.Kafka.ID)
	if err != nil || endpoint.Kind != existing.Kind {
		writeAPIError(w, http.StatusBadRequest, "invalid_platform_endpoint", "platform endpoint kind cannot be changed and all fields must be valid")
		return
	}
	if credential != nil && !s.requireKafkaTargetAccess(w, r, access.CapabilitySecretUpdate, access.Target{}) {
		return
	}
	if request.ClearCredential && !s.requireKafkaTargetAccess(w, r, access.CapabilitySecretDelete, access.Target{}) {
		return
	}
	event := s.platformEndpointAuditEvent(r, "platform.endpoint.update", endpoint, credential != nil, request.ClearCredential)
	if err := s.platformEndpoints.SavePlatformEndpointWithAudit(r.Context(), endpoint, credential, request.ClearCredential, event); err != nil {
		writeAPIError(w, http.StatusConflict, "platform_endpoint_update_failed", "platform endpoint could not be updated")
		return
	}
	writeJSON(w, http.StatusOK, platformEndpointResponse(endpoint, selectedPlatformEndpoint(active, endpoint.Kind).ID == endpoint.ID))
}

func (s Server) deletePlatformEndpoint(w http.ResponseWriter, r *http.Request, endpoint storage.PlatformEndpoint) {
	var request struct {
		Confirmation string `json:"confirmation"`
	}
	if !readJSON(w, r, &request) {
		return
	}
	if request.Confirmation != endpoint.Name {
		writeAPIError(w, http.StatusBadRequest, "confirmation_required", "type the exact endpoint name to confirm deletion")
		return
	}
	active := s.activeCluster(r.Context())
	if !s.requireClusterCapability(w, r, active.Kafka.ID, access.CapabilityClusterUpdate) {
		return
	}
	if endpoint.CredentialRef != "" && !s.requireKafkaTargetAccess(w, r, access.CapabilitySecretDelete, access.Target{}) {
		return
	}
	event := s.platformEndpointAuditEvent(r, "platform.endpoint.delete", endpoint, false, endpoint.CredentialRef != "")
	if err := s.platformEndpoints.DeletePlatformEndpointWithAudit(r.Context(), endpoint.ID, event); err != nil {
		status := http.StatusConflict
		if errors.Is(err, storage.ErrNotFound) {
			status = http.StatusNotFound
		}
		writeAPIError(w, status, "platform_endpoint_delete_failed", "platform endpoint could not be deleted")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s Server) platformEndpointAuditEvent(r *http.Request, operation string, endpoint storage.PlatformEndpoint, credentialChanged, credentialCleared bool) storage.AuditEvent {
	details, _ := json.Marshal(struct {
		Kind                   storage.PlatformEndpointKind `json:"kind"`
		Name                   string                       `json:"name"`
		Enabled                bool                         `json:"enabled"`
		Default                bool                         `json:"default"`
		CredentialChanged      bool                         `json:"credential_changed"`
		CredentialCleared      bool                         `json:"credential_cleared"`
		TaskLogLinksConfigured bool                         `json:"task_log_links_configured"`
	}{endpoint.Kind, endpoint.Name, endpoint.Enabled, endpoint.Default, credentialChanged, credentialCleared, endpoint.TaskLogURLTemplate != ""})
	event := s.newAuditEvent(r, s.currentPrincipal(r), access.CapabilityClusterUpdate, access.Target{ClusterID: endpoint.ClusterID})
	event.ClusterID = endpoint.ClusterID
	event.Operation, event.TargetType, event.TargetName = operation, "platform_endpoint", endpoint.ID
	event.RequestJSON, event.Success = string(details), true
	return event
}
