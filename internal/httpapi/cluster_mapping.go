package httpapi

import (
	"fmt"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type ClusterRequest struct {
	ID                     string                           `json:"id"`
	Name                   string                           `json:"name"`
	BootstrapServers       []string                         `json:"bootstrap_servers"`
	TLSEnabled             bool                             `json:"tls_enabled"`
	TLSServerName          string                           `json:"tls_server_name,omitempty"`
	TLSMinVersion          string                           `json:"tls_min_version,omitempty"`
	SASLMechanism          string                           `json:"sasl_mechanism"`
	KafkaVersion           string                           `json:"kafka_version"`
	ClientID               string                           `json:"client_id,omitempty"`
	RackID                 string                           `json:"rack_id,omitempty"`
	MetadataRefreshMS      int64                            `json:"metadata_refresh_ms,omitempty"`
	MetadataRetryMax       int                              `json:"metadata_retry_max,omitempty"`
	MetadataBackoffMS      int64                            `json:"metadata_backoff_ms,omitempty"`
	DialTimeoutMS          int64                            `json:"dial_timeout_ms,omitempty"`
	ReadTimeoutMS          int64                            `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMS         int64                            `json:"write_timeout_ms,omitempty"`
	ProduceRequiredAcks    string                           `json:"produce_required_acks,omitempty"`
	ProduceIdempotence     string                           `json:"produce_idempotence,omitempty"`
	ProduceRetryMax        int                              `json:"produce_retry_max,omitempty"`
	ProduceRetryBackoffMS  int64                            `json:"produce_retry_backoff_ms,omitempty"`
	ProduceCompression     string                           `json:"produce_compression,omitempty"`
	ProducePartitioner     string                           `json:"produce_partitioner,omitempty"`
	ProduceMaxRecordBytes  int                              `json:"produce_max_record_bytes,omitempty"`
	ProduceMaxRequestBytes int                              `json:"produce_max_request_bytes,omitempty"`
	PlatformEndpoints      []storage.PlatformEndpointExport `json:"platform_endpoints,omitempty"`
	Description            string                           `json:"description"`
	ReadOnly               *bool                            `json:"readonly"`
	Enabled                *bool                            `json:"enabled"`
	TLSMaterials           *ClusterTLSMaterialsRequest      `json:"tls_materials,omitempty"`
	SASLCredentials        *SASLCredentialsRequest          `json:"sasl_credentials,omitempty"`
}

type ClusterImportRequest struct {
	Clusters []ClusterRequest `json:"clusters"`
}

type ClusterTLSMaterialsRequest struct {
	CARef         string `json:"ca_ref"`
	ClientCertRef string `json:"client_cert_ref"`
	ClientKeyRef  string `json:"client_key_ref"`
}

type SASLCredentialsRequest struct {
	Username          string            `json:"username"`
	Password          string            `json:"password"`
	AuthIdentity      string            `json:"auth_identity"`
	SCRAMAuthzID      string            `json:"scram_authz_id"`
	OAuthTokenURL     string            `json:"oauth_token_url"`
	OAuthClientID     string            `json:"oauth_client_id"`
	OAuthClientSecret string            `json:"oauth_client_secret"`
	OAuthScopes       []string          `json:"oauth_scopes"`
	OAuthExtensions   map[string]string `json:"oauth_extensions"`
	KerberosService   string            `json:"kerberos_service"`
	KerberosRealm     string            `json:"kerberos_realm"`
	KerberosConfigRef string            `json:"kerberos_config_ref"`
	KerberosAuthType  string            `json:"kerberos_auth_type"`
	KerberosKeytabRef string            `json:"kerberos_keytab_ref"`
	KerberosCCacheRef string            `json:"kerberos_ccache_ref"`
}

func normalizeClusterRequestSASL(request *ClusterRequest) error {
	mechanism, err := kafka.NormalizeSASLMechanism(request.SASLMechanism)
	if err != nil {
		return fmt.Errorf("%w; supported mechanisms: none, %s", err, strings.Join(kafka.SupportedSASLMechanisms(), ", "))
	}
	request.SASLMechanism = mechanism
	request.KafkaVersion = strings.TrimSpace(request.KafkaVersion)
	if _, err := kafka.ParseRequiredKafkaVersion(request.KafkaVersion); err != nil {
		return err
	}
	request.TLSServerName, err = kafka.NormalizeTLSServerName(request.TLSServerName)
	if err != nil {
		return err
	}
	request.TLSMinVersion, err = kafka.NormalizeTLSMinimumVersion(request.TLSMinVersion)
	if err != nil {
		return err
	}
	request.ClientID = strings.TrimSpace(request.ClientID)
	request.RackID = strings.TrimSpace(request.RackID)
	request.ProduceRequiredAcks = strings.ToLower(strings.TrimSpace(request.ProduceRequiredAcks))
	request.ProduceIdempotence = strings.ToLower(strings.TrimSpace(request.ProduceIdempotence))
	request.ProduceCompression = strings.ToLower(strings.TrimSpace(request.ProduceCompression))
	request.ProducePartitioner = strings.ToLower(strings.TrimSpace(request.ProducePartitioner))
	policy := kafka.ClusterConfig{Name: "validation", BootstrapServers: []string{"validation:9092"}, KafkaVersion: request.KafkaVersion, ClientID: request.ClientID, RackID: request.RackID, MetadataRefresh: time.Duration(request.MetadataRefreshMS) * time.Millisecond, MetadataRetryMax: request.MetadataRetryMax, MetadataBackoff: time.Duration(request.MetadataBackoffMS) * time.Millisecond, DialTimeout: time.Duration(request.DialTimeoutMS) * time.Millisecond, ReadTimeout: time.Duration(request.ReadTimeoutMS) * time.Millisecond, WriteTimeout: time.Duration(request.WriteTimeoutMS) * time.Millisecond, ProduceRequiredAcks: request.ProduceRequiredAcks, ProduceIdempotence: request.ProduceIdempotence, ProduceRetryMax: request.ProduceRetryMax, ProduceRetryBackoff: time.Duration(request.ProduceRetryBackoffMS) * time.Millisecond, ProduceCompression: request.ProduceCompression, ProducePartitioner: request.ProducePartitioner, ProduceMaxRecordBytes: request.ProduceMaxRecordBytes, ProduceMaxRequestBytes: request.ProduceMaxRequestBytes}
	if err := policy.Validate(); err != nil {
		return err
	}
	return nil
}

func clusterRow(cluster storage.Cluster, activeID string) ClusterRow {
	return ClusterRow{
		ID:               cluster.ID,
		Name:             cluster.Name,
		BootstrapServers: splitStoredBootstrap(cluster.BootstrapServers),
		TLSEnabled:       cluster.TLSEnabled,
		TLSServerName:    cluster.TLSServerName,
		TLSMinVersion:    cluster.TLSMinVersion,
		SASLMechanism:    cluster.SASLMechanism,
		KafkaVersion:     cluster.KafkaVersion,
		ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefreshMS: cluster.MetadataRefresh.Milliseconds(), MetadataRetryMax: cluster.MetadataRetryMax, MetadataBackoffMS: cluster.MetadataBackoff.Milliseconds(), DialTimeoutMS: cluster.DialTimeout.Milliseconds(), ReadTimeoutMS: cluster.ReadTimeout.Milliseconds(), WriteTimeoutMS: cluster.WriteTimeout.Milliseconds(),
		ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: cluster.ProduceRetryMax, ProduceRetryBackoffMS: cluster.ProduceRetryBackoff.Milliseconds(), ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: cluster.ProduceMaxRecordBytes, ProduceMaxRequestBytes: cluster.ProduceMaxRequestBytes,
		Description: cluster.Description,
		ReadOnly:    cluster.ReadOnly,
		Enabled:     cluster.Enabled,
		Active:      cluster.ID == activeID,
		CreatedAt:   zeroableTime(cluster.CreatedAt),
		UpdatedAt:   zeroableTime(cluster.UpdatedAt),
	}
}

func clusterRows(clusters []storage.Cluster, activeID string) []ClusterRow {
	rows := make([]ClusterRow, 0, len(clusters))
	for _, cluster := range clusters {
		rows = append(rows, clusterRow(cluster, activeID))
	}
	return rows
}

func applyClusterCapability(row *ClusterRow, snapshot storage.ClusterCapabilitySnapshot, now time.Time) {
	compatible := snapshot.Compatible
	row.KafkaCompatible = &compatible
	row.KafkaCompatibilityError = snapshot.CompatibilityError
	row.KafkaMixedVersion = snapshot.Mixed
	row.KafkaObservedBrokers = snapshot.ObservedBrokerCount
	probedAt := snapshot.ProbedAt.UTC()
	row.KafkaCapabilityProbedAt = &probedAt
	row.KafkaCapabilityStale = !snapshot.ExpiresAt.After(now)
	row.KafkaCapabilitySource = snapshot.Source
}

func exportRows(clusters []storage.ClusterExport) []ClusterRow {
	rows := make([]ClusterRow, 0, len(clusters))
	for _, cluster := range clusters {
		rows = append(rows, ClusterRow{
			ID:               cluster.ID,
			Name:             cluster.Name,
			BootstrapServers: splitStoredBootstrap(cluster.BootstrapServers),
			TLSEnabled:       cluster.TLSEnabled,
			TLSServerName:    cluster.TLSServerName,
			TLSMinVersion:    cluster.TLSMinVersion,
			SASLMechanism:    cluster.SASLMechanism,
			KafkaVersion:     cluster.KafkaVersion,
			ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefreshMS: cluster.MetadataRefreshMS, MetadataRetryMax: cluster.MetadataRetryMax, MetadataBackoffMS: cluster.MetadataBackoffMS, DialTimeoutMS: cluster.DialTimeoutMS, ReadTimeoutMS: cluster.ReadTimeoutMS, WriteTimeoutMS: cluster.WriteTimeoutMS,
			ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: cluster.ProduceRetryMax, ProduceRetryBackoffMS: cluster.ProduceRetryBackoffMS, ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: cluster.ProduceMaxRecordBytes, ProduceMaxRequestBytes: cluster.ProduceMaxRequestBytes,
			PlatformEndpoints: cluster.PlatformEndpoints,
			Description:       cluster.Description,
			ReadOnly:          cluster.ReadOnly,
			Enabled:           cluster.Enabled,
		})
	}
	return rows
}

func clusterFromRequest(request ClusterRequest, existing storage.Cluster) storage.Cluster {
	readOnly := true
	if request.ReadOnly != nil {
		readOnly = *request.ReadOnly
	} else if existing.ID != "" {
		readOnly = existing.ReadOnly
	}
	enabled := true
	if request.Enabled != nil {
		enabled = *request.Enabled
	} else if existing.ID != "" {
		enabled = existing.Enabled
	}
	return storage.Cluster{
		ID:               strings.TrimSpace(request.ID),
		Name:             strings.TrimSpace(request.Name),
		BootstrapServers: strings.Join(normalizeBootstrapServers(request.BootstrapServers), ","),
		TLSEnabled:       request.TLSEnabled,
		TLSServerName:    strings.TrimSpace(request.TLSServerName),
		TLSMinVersion:    strings.TrimSpace(request.TLSMinVersion),
		SASLMechanism:    strings.TrimSpace(request.SASLMechanism),
		KafkaVersion:     strings.TrimSpace(request.KafkaVersion),
		ClientID:         strings.TrimSpace(request.ClientID), RackID: strings.TrimSpace(request.RackID), MetadataRefresh: time.Duration(request.MetadataRefreshMS) * time.Millisecond, MetadataRetryMax: request.MetadataRetryMax, MetadataBackoff: time.Duration(request.MetadataBackoffMS) * time.Millisecond, DialTimeout: time.Duration(request.DialTimeoutMS) * time.Millisecond, ReadTimeout: time.Duration(request.ReadTimeoutMS) * time.Millisecond, WriteTimeout: time.Duration(request.WriteTimeoutMS) * time.Millisecond,
		ProduceRequiredAcks: strings.TrimSpace(request.ProduceRequiredAcks), ProduceIdempotence: strings.TrimSpace(request.ProduceIdempotence), ProduceRetryMax: request.ProduceRetryMax, ProduceRetryBackoff: time.Duration(request.ProduceRetryBackoffMS) * time.Millisecond, ProduceCompression: strings.TrimSpace(request.ProduceCompression), ProducePartitioner: strings.TrimSpace(request.ProducePartitioner), ProduceMaxRecordBytes: request.ProduceMaxRecordBytes, ProduceMaxRequestBytes: request.ProduceMaxRequestBytes,
		SecretRef:   existing.SecretRef,
		Description: strings.TrimSpace(request.Description),
		ReadOnly:    readOnly,
		Enabled:     enabled,
	}
}

func exportFromRequest(request ClusterRequest) storage.ClusterExport {
	readOnly := true
	if request.ReadOnly != nil {
		readOnly = *request.ReadOnly
	}
	enabled := true
	if request.Enabled != nil {
		enabled = *request.Enabled
	}
	return storage.ClusterExport{
		ID:               strings.TrimSpace(request.ID),
		Name:             strings.TrimSpace(request.Name),
		BootstrapServers: strings.Join(normalizeBootstrapServers(request.BootstrapServers), ","),
		TLSEnabled:       request.TLSEnabled,
		TLSServerName:    strings.TrimSpace(request.TLSServerName),
		TLSMinVersion:    strings.TrimSpace(request.TLSMinVersion),
		SASLMechanism:    strings.TrimSpace(request.SASLMechanism),
		KafkaVersion:     strings.TrimSpace(request.KafkaVersion),
		ClientID:         strings.TrimSpace(request.ClientID), RackID: strings.TrimSpace(request.RackID), MetadataRefreshMS: request.MetadataRefreshMS, MetadataRetryMax: request.MetadataRetryMax, MetadataBackoffMS: request.MetadataBackoffMS, DialTimeoutMS: request.DialTimeoutMS, ReadTimeoutMS: request.ReadTimeoutMS, WriteTimeoutMS: request.WriteTimeoutMS,
		ProduceRequiredAcks: strings.TrimSpace(request.ProduceRequiredAcks), ProduceIdempotence: strings.TrimSpace(request.ProduceIdempotence), ProduceRetryMax: request.ProduceRetryMax, ProduceRetryBackoffMS: request.ProduceRetryBackoffMS, ProduceCompression: strings.TrimSpace(request.ProduceCompression), ProducePartitioner: strings.TrimSpace(request.ProducePartitioner), ProduceMaxRecordBytes: request.ProduceMaxRecordBytes, ProduceMaxRequestBytes: request.ProduceMaxRequestBytes,
		PlatformEndpoints: request.PlatformEndpoints,
		Description:       strings.TrimSpace(request.Description),
		ReadOnly:          readOnly,
		Enabled:           enabled,
	}
}

func normalizeBootstrapServers(values []string) []string {
	servers := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			servers = append(servers, value)
		}
	}
	return servers
}

func splitStoredBootstrap(value string) []string {
	return normalizeBootstrapServers(strings.Split(value, ","))
}

func zeroableTime(value time.Time) time.Time {
	if value.IsZero() {
		return time.Time{}
	}
	return value.UTC()
}
