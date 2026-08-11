package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type activeClusterContextKey struct{}

type SessionClusterStore interface {
	GetSessionCluster(context.Context, string, string) (storage.Cluster, error)
	SelectSessionClusterWithAudit(context.Context, string, string, storage.AuditEvent) error
	ClearSessionCluster(context.Context, string) error
}

type activeClusterConfig struct {
	Kafka             kafka.ClusterConfig
	SchemaRegistryURL string
	KSQLDBURL         string
	KafkaConnectURL   string
	SchemaEndpoint    storage.PlatformEndpoint
	KSQLEndpoint      storage.PlatformEndpoint
	ConnectEndpoint   storage.PlatformEndpoint
	SchemaCredential  storage.PlatformCredential
	KSQLCredential    storage.PlatformCredential
	ConnectCredential storage.PlatformCredential
}

func (s Server) activeCluster(ctx context.Context) activeClusterConfig {
	if active, ok := ctx.Value(activeClusterContextKey{}).(activeClusterConfig); ok {
		return active
	}
	return activeClusterConfig{Kafka: s.cluster, SchemaRegistryURL: s.schemaURL, KSQLDBURL: s.ksqlURL, KafkaConnectURL: s.connectURL}
}

func (s Server) loadActiveCluster(ctx context.Context) (activeClusterConfig, error) {
	if s.sessionClusters == nil {
		active := s.activeCluster(ctx)
		principal, ok := principalFromContext(ctx)
		if ok && active.Kafka.ID != "" {
			if err := s.resolveSessionPlatformEndpoints(ctx, clusterSelectionSessionID(principal), active.Kafka.ID, &active); err != nil {
				return activeClusterConfig{}, err
			}
		}
		return active, nil
	}
	principal, ok := principalFromContext(ctx)
	if !ok {
		return activeClusterConfig{}, fmt.Errorf("authenticated principal is missing")
	}
	sessionID := clusterSelectionSessionID(principal)
	stored, err := s.sessionClusters.GetSessionCluster(ctx, sessionID, s.cluster.ID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return noAssignedClusterConfig(s.requestLimit), nil
		}
		return activeClusterConfig{}, fmt.Errorf("load session cluster: %w", err)
	}
	if _, versionErr := kafka.ParseRequiredKafkaVersion(stored.KafkaVersion); versionErr != nil {
		_ = s.sessionClusters.ClearSessionCluster(ctx, sessionID)
		stored, err = s.firstAvailableCluster(ctx, principal)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				return noAssignedClusterConfig(s.requestLimit), nil
			}
			return activeClusterConfig{}, err
		}
	}
	available, err := s.clusterAvailableToPrincipal(ctx, principal, stored.ID)
	if err != nil {
		return activeClusterConfig{}, err
	}
	if !available {
		_ = s.sessionClusters.ClearSessionCluster(ctx, sessionID)
		stored, err = s.firstAvailableCluster(ctx, principal)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				return noAssignedClusterConfig(s.requestLimit), nil
			}
			return activeClusterConfig{}, err
		}
	}
	active := activeClusterConfigFromStorage(stored, s.requestLimit)
	if s.platformEndpoints == nil && stored.ID == s.cluster.ID {
		active.SchemaRegistryURL = s.schemaURL
		active.KSQLDBURL = s.ksqlURL
		active.KafkaConnectURL = s.connectURL
	}
	if err := s.resolveSessionPlatformEndpoints(ctx, sessionID, stored.ID, &active); err != nil {
		return activeClusterConfig{}, err
	}
	return active, nil
}

func (s Server) resolveSessionPlatformEndpoints(ctx context.Context, sessionID, clusterID string, active *activeClusterConfig) error {
	if s.platformEndpoints == nil {
		return nil
	}
	resolutions := []struct {
		kind storage.PlatformEndpointKind
		set  func(storage.PlatformEndpoint)
	}{
		{storage.PlatformSchemaRegistry, func(endpoint storage.PlatformEndpoint) {
			active.SchemaEndpoint = endpoint
			active.SchemaRegistryURL = endpoint.URL
		}},
		{storage.PlatformKSQLDB, func(endpoint storage.PlatformEndpoint) {
			active.KSQLEndpoint = endpoint
			active.KSQLDBURL = endpoint.URL
		}},
		{storage.PlatformKafkaConnect, func(endpoint storage.PlatformEndpoint) {
			active.ConnectEndpoint = endpoint
			active.KafkaConnectURL = endpoint.URL
		}},
	}
	for _, resolution := range resolutions {
		endpoint, err := s.platformEndpoints.GetSessionPlatformEndpoint(ctx, sessionID, clusterID, resolution.kind)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("resolve session %s endpoint: %w", resolution.kind, err)
		}
		resolution.set(endpoint)
		if endpoint.CredentialRef == "" {
			continue
		}
		credential, err := s.platformEndpoints.GetPlatformCredential(ctx, endpoint.CredentialRef)
		if err != nil {
			return fmt.Errorf("resolve session %s endpoint credential: %w", resolution.kind, err)
		}
		switch resolution.kind {
		case storage.PlatformSchemaRegistry:
			active.SchemaCredential = credential
		case storage.PlatformKSQLDB:
			active.KSQLCredential = credential
		case storage.PlatformKafkaConnect:
			active.ConnectCredential = credential
		}
	}
	return nil
}

func noAssignedClusterConfig(timeout time.Duration) activeClusterConfig {
	return activeClusterConfig{Kafka: kafka.ClusterConfig{Name: "No cluster assigned", ReadOnly: true, Timeout: timeout}}
}

func activeClusterConfigFromStorage(stored storage.Cluster, timeout time.Duration) activeClusterConfig {
	return activeClusterConfig{
		Kafka: kafka.ConfigFromStoredCluster(stored, timeout),
	}
}

func (s Server) requestWithSessionCluster(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	active, err := s.loadActiveCluster(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "session_cluster_unavailable", "no available cluster is assigned to this session")
		return r, false
	}
	return r.WithContext(activeClusterContext(r.Context(), active)), true
}

func clusterSelectionSessionID(principal accessPrincipal) string {
	if principal.SessionID != "" {
		return storage.SessionClusterSelectionID(principal.Source, principal.SessionID)
	}
	return "development:" + principal.Source + ":" + principal.ID
}

func activeClusterContext(ctx context.Context, active activeClusterConfig) context.Context {
	return context.WithValue(ctx, activeClusterContextKey{}, active)
}

func (s Server) clusterAvailableToPrincipal(ctx context.Context, principal accessPrincipal, clusterID string) (bool, error) {
	group, err := s.effectiveGroup(ctx, principal)
	if err != nil {
		return false, err
	}
	if group.ID == access.GroupRoot || group.ID == access.GroupAdmin {
		return true, nil
	}
	if s.access == nil {
		return false, nil
	}
	assignments, err := s.access.ListClusterUserAssignments(ctx, clusterID)
	if err != nil {
		return false, err
	}
	for _, assignment := range assignments {
		if assignment.PrincipalSource == principal.Source && assignment.PrincipalID == principal.ID {
			return true, nil
		}
	}
	return false, nil
}

func (s Server) firstAvailableCluster(ctx context.Context, principal accessPrincipal) (storage.Cluster, error) {
	if s.clusters == nil {
		return storage.Cluster{}, storage.ErrNotFound
	}
	clusters, err := s.clusters.ListClusters(ctx)
	if err != nil {
		return storage.Cluster{}, err
	}
	var fallback storage.Cluster
	for _, cluster := range clusters {
		if !cluster.Enabled {
			continue
		}
		if _, err := kafka.ParseRequiredKafkaVersion(cluster.KafkaVersion); err != nil {
			continue
		}
		available, err := s.clusterAvailableToPrincipal(ctx, principal, cluster.ID)
		if err != nil {
			return storage.Cluster{}, err
		}
		if !available {
			continue
		}
		if cluster.ID == s.cluster.ID {
			return cluster, nil
		}
		if fallback.ID == "" {
			fallback = cluster
		}
	}
	if fallback.ID == "" {
		return storage.Cluster{}, storage.ErrNotFound
	}
	return fallback, nil
}
