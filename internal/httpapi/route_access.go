package httpapi

import (
	"net/http"
	"net/url"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/access"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (s Server) requireRouteAccess(w http.ResponseWriter, r *http.Request) bool {
	cluster := s.activeCluster(r.Context()).Kafka
	request, ok := routeAccessRequest(r, cluster.ID, cluster.ReadOnly)
	if !ok {
		return true
	}
	decision, err := s.evaluatePrincipalAccess(r.Context(), s.currentPrincipal(r), request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return false
	}
	if decision.Allowed {
		return true
	}
	message := decision.Reason
	if message == "" {
		message = "capability is required"
	}
	if err := s.recordAuthorizationDeniedAudit(r, request, message); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record authorization decision failed")
		return false
	}
	writeAPIError(w, http.StatusForbidden, "forbidden", message)
	return false
}

func routeAccessRequest(r *http.Request, activeClusterID string, readOnly bool) (access.EvaluationRequest, bool) {
	path := r.URL.Path
	target := access.Target{ClusterID: activeClusterID}
	capability := access.Capability("")

	switch {
	case path == "/api/v1/bootstrap" || path == "/api/v1/overview" || strings.HasPrefix(path, "/api/v1/watch/metadata") || strings.HasPrefix(path, "/api/v1/watch/operations"):
		capability = access.CapabilityClusterView
	case path == "/api/v1/cluster-features":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityClusterView
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/brokers/configs" && r.Method != http.MethodGet && r.Method != http.MethodHead:
		capability = access.CapabilityBrokerAlterConfig
	case path == "/api/v1/brokers" || path == "/api/v1/brokers/refresh" || path == "/api/v1/brokers/features" || path == "/api/v1/brokers/storage" || path == "/api/v1/brokers/configs":
		capability = access.CapabilityBrokerView
	case path == "/api/v1/topics":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityTopicList
		} else {
			return access.EvaluationRequest{}, false
		}
	case strings.HasPrefix(path, "/api/v1/topics/"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityTopicView
			target.Topic = firstPathSegment(pathTail(path, "/api/v1/topics/"))
		} else {
			return access.EvaluationRequest{}, false
		}
	case strings.HasPrefix(path, "/api/v1/messages"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityMessageRead
			target.Topic = r.URL.Query().Get("topic")
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/message-masking":
		capability = access.CapabilityMessageMasking
	case strings.HasPrefix(path, "/api/v1/consumer-groups"):
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			return access.EvaluationRequest{}, false
		}
		capability = access.CapabilityConsumerGroupView
		target.ConsumerGroup = firstPathSegment(pathTail(path, "/api/v1/consumer-groups/"))
	case path == "/api/v1/acls":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityACLView
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/acls/delete-preview":
		return access.EvaluationRequest{}, false
	case path == "/api/v1/quotas":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityQuotaView
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/scram":
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilitySCRAMView
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/reassignments":
		capability = access.CapabilityTopicView
	case strings.HasPrefix(path, "/api/v1/reassignments/"):
		return access.EvaluationRequest{}, false
	case path == "/api/v1/operations":
		capability = access.CapabilityClusterView
	case path == "/api/v1/leadership/preferred" || path == "/api/v1/leadership/unclean":
		return access.EvaluationRequest{}, false
	case strings.HasPrefix(path, "/api/v1/schema-registry"):
		capability = schemaRegistryRouteCapability(r)
		target.SchemaSubject = firstPathSegment(pathTail(path, "/api/v1/schema-registry/subjects/"))
	case strings.HasPrefix(path, "/api/v1/ksqldb"):
		capability, target.KSQLDBObject = ksqlDBRouteAccess(r)
		if capability == "" {
			return access.EvaluationRequest{}, false
		}
	case strings.HasPrefix(path, "/api/v1/kafka-connect"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityKafkaConnectRead
			if path == "/api/v1/kafka-connect/plugins" || path == "/api/v1/kafka-connect/worker" || strings.HasPrefix(path, "/api/v1/kafka-connect/catalog") {
				capability = access.CapabilityKafkaConnectClusterRead
			}
		} else {
			capability = kafkaConnectMutationRouteCapability(r)
		}
	case strings.HasPrefix(path, "/api/v1/platform/endpoints"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = platformEndpointCapability(storage.PlatformEndpointKind(r.URL.Query().Get("kind")))
			if capability == "" {
				return access.EvaluationRequest{}, false
			}
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/settings":
		capability = access.CapabilitySettingsView
	case path == "/api/v1/certificates" || strings.HasPrefix(path, "/api/v1/certificates/") || path == "/api/v1/kerberos-materials" || strings.HasPrefix(path, "/api/v1/kerberos-materials/"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilitySecretRead
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/audit" || strings.HasPrefix(path, "/api/v1/watch/audit"):
		capability = access.CapabilityAuditView
	case path == "/api/v1/access/principals":
		capability = access.CapabilityUserAdminRead
	case path == "/api/v1/access/effective":
		return access.EvaluationRequest{}, false
	case strings.HasPrefix(path, "/api/v1/access/roles") || strings.HasPrefix(path, "/api/v1/access/users/"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityUserAdminRead
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/access/capabilities" || path == "/api/v1/access/groups" || strings.HasPrefix(path, "/api/v1/access/groups/"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			capability = access.CapabilityUserAdminRead
		} else {
			return access.EvaluationRequest{}, false
		}
	case path == "/api/v1/clusters" || strings.HasPrefix(path, "/api/v1/clusters/"):
		target.ClusterID = clusterIDFromPath(path, activeClusterID)
		if strings.HasSuffix(path, "/select") && r.Method == http.MethodPost {
			capability = access.CapabilityClusterView
		} else if path == "/api/v1/clusters/export" || path == "/api/v1/clusters/import" || r.Method == http.MethodPut || r.Method == http.MethodDelete || (r.Method == http.MethodPost && path == "/api/v1/clusters") {
			return access.EvaluationRequest{}, false
		} else {
			capability = access.CapabilityClusterView
		}
	default:
		return access.EvaluationRequest{}, false
	}

	return access.EvaluationRequest{
		Capability: capability,
		Target:     target,
		ClusterPolicy: access.ClusterPolicy{
			ReadOnly:        readOnly,
			CredentialsMode: access.CredentialsModeReadWrite,
		},
	}, true
}

func ksqlDBRouteAccess(r *http.Request) (access.Capability, string) {
	path := r.URL.Path
	if r.Method == http.MethodPost {
		// Body-derived targets are authorized by their handlers after bounded
		// decoding and server-side statement classification.
		return "", ""
	}
	switch {
	case path == "/api/v1/ksqldb/query":
		return access.CapabilityKSQLDBPullQuery, strings.TrimSpace(r.URL.Query().Get("source"))
	case strings.HasPrefix(path, "/api/v1/ksqldb/sources/"):
		return access.CapabilityKSQLDBMetadataRead, firstPathSegment(pathTail(path, "/api/v1/ksqldb/sources/"))
	case strings.HasPrefix(path, "/api/v1/ksqldb/queries/"):
		return access.CapabilityKSQLDBMetadataRead, firstPathSegment(pathTail(path, "/api/v1/ksqldb/queries/"))
	default:
		return access.CapabilityKSQLDBMetadataRead, ""
	}
}

func (s Server) requireKafkaTargetAccess(w http.ResponseWriter, r *http.Request, capability access.Capability, target access.Target) bool {
	cluster := s.activeCluster(r.Context()).Kafka
	target.ClusterID = cluster.ID
	request := access.EvaluationRequest{
		Capability: capability,
		Target:     target,
		ClusterPolicy: access.ClusterPolicy{
			ReadOnly:        cluster.ReadOnly,
			CredentialsMode: access.CredentialsModeReadWrite,
		},
	}
	decision, err := s.evaluatePrincipalAccess(r.Context(), s.currentPrincipal(r), request)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "effective_access_failed", "effective access is unavailable")
		return false
	}
	if decision.Allowed {
		return true
	}
	message := decision.Reason
	if message == "" {
		message = "capability is required"
	}
	if err := s.recordAuthorizationDeniedAudit(r, request, message); err != nil {
		writeAPIError(w, http.StatusInternalServerError, "audit_failed", "record authorization decision failed")
		return false
	}
	writeAPIError(w, http.StatusForbidden, "forbidden", message)
	return false
}

func clusterIDFromPath(path, fallback string) string {
	tail := pathTail(path, "/api/v1/clusters/")
	id := firstPathSegment(tail)
	if id == "" || id == "export" || id == "import" {
		return fallback
	}
	return id
}

func kafkaConnectMutationRouteCapability(r *http.Request) access.Capability {
	path := r.URL.Path
	switch {
	case strings.Contains(path, "/catalog/") && strings.Contains(path, "/install/"):
		return access.CapabilityKafkaConnectInstallPlugin
	case strings.Contains(path, "/catalog/") && strings.Contains(path, "/remove/"):
		return access.CapabilityKafkaConnectRemovePlugin
	case strings.Contains(path, "/offsets"):
		return access.CapabilityKafkaConnectManageOffsets
	case r.Method == http.MethodPost && path == "/api/v1/kafka-connect/connectors":
		return access.CapabilityKafkaConnectCreate
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/config/preview"):
		return access.CapabilityKafkaConnectUpdate
	case r.Method == http.MethodPut && (strings.HasSuffix(path, "/config") || strings.HasSuffix(path, "/validate")):
		return access.CapabilityKafkaConnectUpdate
	case r.Method == http.MethodDelete:
		return access.CapabilityKafkaConnectDelete
	default:
		return access.CapabilityKafkaConnectControlState
	}
}

func schemaRegistryRouteCapability(r *http.Request) access.Capability {
	path := r.URL.Path
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return access.CapabilitySchemaRegistryRead
	}
	if r.Method == http.MethodPut && (path == "/api/v1/schema-registry/config" || strings.HasSuffix(path, "/config")) {
		return access.CapabilitySchemaRegistryUpdateCompatibility
	}
	if r.Method == http.MethodDelete && strings.HasSuffix(path, "/config") {
		return access.CapabilitySchemaRegistryUpdateCompatibility
	}
	if r.Method == http.MethodPost && (strings.HasSuffix(path, "/versions") || strings.HasSuffix(path, "/versions/preview")) {
		return access.CapabilitySchemaRegistryCreate
	}
	if r.Method == http.MethodDelete && strings.Contains(path, "/versions/") {
		return access.CapabilitySchemaRegistryDeleteVersion
	}
	if r.Method == http.MethodDelete {
		return access.CapabilitySchemaRegistryDeleteSubject
	}
	return access.CapabilitySchemaRegistryRead
}

func pathTail(path, prefix string) string {
	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	value, err := url.PathUnescape(strings.TrimPrefix(path, prefix))
	if err != nil {
		return ""
	}
	return value
}

func firstPathSegment(value string) string {
	value = strings.Trim(value, "/")
	if before, _, ok := strings.Cut(value, "/"); ok {
		return before
	}
	return value
}
