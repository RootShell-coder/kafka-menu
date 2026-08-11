package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type platformEndpointRow struct {
	ID               string                       `json:"id"`
	Kind             storage.PlatformEndpointKind `json:"kind"`
	Name             string                       `json:"name"`
	Enabled          bool                         `json:"enabled"`
	Default          bool                         `json:"default"`
	Selected         bool                         `json:"selected"`
	RequestTimeoutMS int64                        `json:"request_timeout_ms"`
	RowLimit         int                          `json:"row_limit"`
	ByteLimit        int64                        `json:"byte_limit"`
	HealthStatus     string                       `json:"health_status"`
	HealthCheckedAt  time.Time                    `json:"health_checked_at,omitempty"`
	LastError        string                       `json:"last_error,omitempty"`
	CredentialsSet   bool                         `json:"credentials_configured"`
	TaskLogLinksSet  bool                         `json:"task_log_links_configured"`
}

type PlatformEndpointStore interface {
	ListPlatformEndpoints(context.Context, string, storage.PlatformEndpointKind) ([]storage.PlatformEndpoint, error)
	GetPlatformEndpoint(context.Context, string) (storage.PlatformEndpoint, error)
	UpdatePlatformEndpointHealth(context.Context, string, bool, string) error
	GetSessionPlatformEndpoint(context.Context, string, string, storage.PlatformEndpointKind) (storage.PlatformEndpoint, error)
	SelectSessionPlatformEndpointWithAudit(context.Context, string, string, storage.PlatformEndpointKind, string, storage.AuditEvent) error
	GetPlatformCredential(context.Context, string) (storage.PlatformCredential, error)
	SavePlatformEndpointWithAudit(context.Context, storage.PlatformEndpoint, *storage.PlatformCredential, bool, storage.AuditEvent) error
	DeletePlatformEndpointWithAudit(context.Context, string, storage.AuditEvent) error
}

func (s Server) updateSelectedPlatformEndpointHealth(ctx context.Context, kind storage.PlatformEndpointKind, operationErr error) {
	if s.platformEndpoints == nil {
		return
	}
	endpoint := selectedPlatformEndpoint(s.activeCluster(ctx), kind)
	if endpoint.ID == "" {
		return
	}
	message := ""
	if operationErr != nil {
		message = sanitizedOperationError(operationErr)
	}
	_ = s.platformEndpoints.UpdatePlatformEndpointHealth(ctx, endpoint.ID, operationErr == nil, message)
}

type platformEndpointsResponse struct {
	ServerTime time.Time             `json:"server_time"`
	Endpoints  []platformEndpointRow `json:"endpoints"`
}

func (s Server) handlePlatformEndpoints(w http.ResponseWriter, r *http.Request) {
	if s.platformEndpoints == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "platform_endpoints_unavailable", "platform endpoint storage is unavailable")
		return
	}
	if r.Method == http.MethodPost {
		s.createPlatformEndpoint(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet+", "+http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	kind, ok := parsePlatformEndpointKind(r.URL.Query().Get("kind"))
	if !ok {
		writeAPIError(w, http.StatusBadRequest, "invalid_platform_kind", "supported platform kinds are schema_registry, ksqldb and kafka_connect")
		return
	}
	active := s.activeCluster(r.Context())
	endpoints, err := s.platformEndpoints.ListPlatformEndpoints(r.Context(), active.Kafka.ID, kind)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "platform_endpoints_failed", "platform endpoints are unavailable")
		return
	}
	selectedID := selectedPlatformEndpoint(active, kind).ID
	rows := make([]platformEndpointRow, 0, len(endpoints))
	for _, endpoint := range endpoints {
		rows = append(rows, platformEndpointResponse(endpoint, endpoint.ID == selectedID))
	}
	writeJSON(w, http.StatusOK, platformEndpointsResponse{ServerTime: time.Now().UTC(), Endpoints: rows})
}

func (s Server) handlePlatformEndpointPath(w http.ResponseWriter, r *http.Request) {
	selectRequest := r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/select")
	mutationRequest := r.Method == http.MethodPut || r.Method == http.MethodDelete
	if !selectRequest && !mutationRequest {
		w.Header().Set("Allow", http.MethodPost+", "+http.MethodPut+", "+http.MethodDelete)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	if s.platformEndpoints == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "platform_endpoints_unavailable", "platform endpoint storage is unavailable")
		return
	}
	id := firstPathSegment(pathTail(r.URL.Path, "/api/v1/platform/endpoints/"))
	endpoint, err := s.platformEndpoints.GetPlatformEndpoint(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		writeAPIError(w, http.StatusNotFound, "platform_endpoint_not_found", "platform endpoint was not found")
		return
	}
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "platform_endpoint_failed", "platform endpoint is unavailable")
		return
	}
	active := s.activeCluster(r.Context())
	if endpoint.ClusterID != active.Kafka.ID {
		writeAPIError(w, http.StatusNotFound, "platform_endpoint_not_found", "platform endpoint was not found")
		return
	}
	if r.Method == http.MethodPut {
		s.updatePlatformEndpoint(w, r, endpoint)
		return
	}
	if r.Method == http.MethodDelete {
		s.deletePlatformEndpoint(w, r, endpoint)
		return
	}
	capability := platformEndpointCapability(endpoint.Kind)
	if endpoint.ClusterID != active.Kafka.ID || capability == "" || !s.requireKafkaTargetAccess(w, r, capability, access.Target{}) {
		if endpoint.ClusterID != active.Kafka.ID || capability == "" {
			writeAPIError(w, http.StatusNotFound, "platform_endpoint_not_found", "platform endpoint was not found")
		}
		return
	}
	principal := s.currentPrincipal(r)
	event := s.newAuditEvent(r, principal, capability, access.Target{ClusterID: active.Kafka.ID})
	event.ClusterID, event.ClusterName = active.Kafka.ID, active.Kafka.Name
	event.Operation, event.TargetType, event.TargetName, event.Success = "platform.endpoint.select", "platform_endpoint", endpoint.ID, true
	if err := s.platformEndpoints.SelectSessionPlatformEndpointWithAudit(r.Context(), clusterSelectionSessionID(principal), active.Kafka.ID, endpoint.Kind, endpoint.ID, event); err != nil {
		writeAPIError(w, http.StatusConflict, "platform_endpoint_select_failed", "platform endpoint could not be selected")
		return
	}
	writeJSON(w, http.StatusOK, platformEndpointResponse(endpoint, true))
}

func parsePlatformEndpointKind(value string) (storage.PlatformEndpointKind, bool) {
	kind := storage.PlatformEndpointKind(strings.TrimSpace(value))
	switch kind {
	case storage.PlatformSchemaRegistry, storage.PlatformKSQLDB, storage.PlatformKafkaConnect:
		return kind, true
	default:
		return "", false
	}
}

func platformEndpointCapability(kind storage.PlatformEndpointKind) access.Capability {
	switch kind {
	case storage.PlatformSchemaRegistry:
		return access.CapabilitySchemaRegistryRead
	case storage.PlatformKSQLDB:
		return access.CapabilityKSQLDBMetadataRead
	case storage.PlatformKafkaConnect:
		return access.CapabilityKafkaConnectClusterRead
	default:
		return ""
	}
}

func selectedPlatformEndpoint(active activeClusterConfig, kind storage.PlatformEndpointKind) storage.PlatformEndpoint {
	switch kind {
	case storage.PlatformSchemaRegistry:
		return active.SchemaEndpoint
	case storage.PlatformKSQLDB:
		return active.KSQLEndpoint
	case storage.PlatformKafkaConnect:
		return active.ConnectEndpoint
	default:
		return storage.PlatformEndpoint{}
	}
}

func platformEndpointResponse(endpoint storage.PlatformEndpoint, selected bool) platformEndpointRow {
	return platformEndpointRow{
		ID: endpoint.ID, Kind: endpoint.Kind, Name: endpoint.Name, Enabled: endpoint.Enabled, Default: endpoint.Default, Selected: selected,
		RequestTimeoutMS: endpoint.RequestTimeout.Milliseconds(), RowLimit: endpoint.RowLimit, ByteLimit: endpoint.ByteLimit,
		HealthStatus: endpoint.HealthStatus, HealthCheckedAt: endpoint.HealthCheckedAt, LastError: endpoint.LastError,
		CredentialsSet: endpoint.CredentialRef != "", TaskLogLinksSet: endpoint.TaskLogURLTemplate != "",
	}
}
