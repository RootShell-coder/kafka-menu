package httpapi

import (
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type BootstrapResponse struct {
	Service       string           `json:"service"`
	Version       string           `json:"version"`
	ServerTime    time.Time        `json:"server_time"`
	ErrorMessage  string           `json:"error_message,omitempty"`
	ActiveCluster ClusterSummary   `json:"active_cluster"`
	Capabilities  CapabilityState  `json:"capabilities"`
	Navigation    []NavigationItem `json:"navigation"`
	Metrics       []Metric         `json:"metrics"`
	Topics        []TopicRow       `json:"topics"`
	AuditEvents   []AuditEventRow  `json:"audit_events"`
	APIStrategy   APIStrategy      `json:"api_strategy"`
}

type OverviewResponse struct {
	ServerTime    time.Time       `json:"server_time"`
	ErrorMessage  string          `json:"error_message,omitempty"`
	ActiveCluster ClusterSummary  `json:"active_cluster"`
	Capabilities  CapabilityState `json:"capabilities"`
	Metrics       []Metric        `json:"metrics"`
}

type TopicsResponse struct {
	ServerTime    time.Time  `json:"server_time"`
	ErrorMessage  string     `json:"error_message,omitempty"`
	Topics        []TopicRow `json:"topics"`
	Total         int        `json:"total"`
	NextPageToken string     `json:"next_page_token,omitempty"`
}

type MetadataSnapshotResponse struct {
	ServerTime    time.Time       `json:"server_time"`
	ErrorMessage  string          `json:"error_message,omitempty"`
	ActiveCluster ClusterSummary  `json:"active_cluster"`
	Capabilities  CapabilityState `json:"capabilities"`
	Metrics       []Metric        `json:"metrics"`
	Topics        []TopicRow      `json:"topics"`
	TotalTopics   int             `json:"total_topics"`
}

type SessionContextInvalidatedResponse struct {
	ServerTime time.Time `json:"server_time"`
	Reason     string    `json:"reason"`
}

type AuditTailResponse struct {
	ServerTime   time.Time       `json:"server_time"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Events       []AuditEventRow `json:"events"`
	Total        int             `json:"total"`
}

type AuditListResponse struct {
	ServerTime    time.Time       `json:"server_time"`
	Events        []AuditEventRow `json:"events"`
	Total         int             `json:"total"`
	NextPageToken string          `json:"next_page_token,omitempty"`
}

type OperationProgressResponse struct {
	ServerTime time.Time             `json:"server_time"`
	Operations []DurableOperationRow `json:"operations"`
	Total      int                   `json:"total"`
	Note       string                `json:"note,omitempty"`
}

type OperationResponse struct {
	OperationID string                    `json:"operation_id,omitempty"`
	Duplicate   bool                      `json:"duplicate,omitempty"`
	Operation   string                    `json:"operation"`
	Status      string                    `json:"status"`
	Targets     []OperationTargetResponse `json:"targets"`
}

type OperationTargetResponse struct {
	Type      string                  `json:"type"`
	Name      string                  `json:"name,omitempty"`
	Topic     string                  `json:"topic,omitempty"`
	Partition *int32                  `json:"partition,omitempty"`
	Status    string                  `json:"status"`
	Error     *OperationErrorResponse `json:"error,omitempty"`
}

type OperationErrorResponse struct {
	Code           string `json:"code"`
	Message        string `json:"message"`
	Retriable      bool   `json:"retriable"`
	OutcomeUnknown bool   `json:"outcome_unknown"`
}

type TopicDetailResponse struct {
	ServerTime   time.Time      `json:"server_time"`
	ErrorMessage string         `json:"error_message,omitempty"`
	Topic        TopicDetailRow `json:"topic"`
}

type CreateTopicRequest struct {
	Name              string            `json:"name"`
	Partitions        int32             `json:"partitions"`
	ReplicationFactor int16             `json:"replication_factor"`
	Configs           map[string]string `json:"configs,omitempty"`
	ValidateOnly      bool              `json:"validate_only"`
}

type CreatePartitionsRequest struct {
	TotalPartitions int32 `json:"total_partitions"`
	ValidateOnly    bool  `json:"validate_only"`
}

type DeleteTopicRequest struct {
	ConfirmTopic string `json:"confirm_topic"`
}

type AlterTopicConfigsRequest struct {
	Set          map[string]string `json:"set,omitempty"`
	Delete       []string          `json:"delete,omitempty"`
	ValidateOnly bool              `json:"validate_only"`
}

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type ClusterSummary struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Bootstrap string `json:"bootstrap"`
	ReadOnly  bool   `json:"readonly"`
	Enabled   bool   `json:"enabled"`
}

type ClusterRow struct {
	ID                      string                           `json:"id"`
	Name                    string                           `json:"name"`
	BootstrapServers        []string                         `json:"bootstrap_servers"`
	TLSEnabled              bool                             `json:"tls_enabled"`
	TLSServerName           string                           `json:"tls_server_name,omitempty"`
	TLSMinVersion           string                           `json:"tls_min_version,omitempty"`
	SASLMechanism           string                           `json:"sasl_mechanism,omitempty"`
	KafkaVersion            string                           `json:"kafka_version"`
	KafkaCompatible         *bool                            `json:"kafka_compatible,omitempty"`
	KafkaCompatibilityError string                           `json:"kafka_compatibility_error,omitempty"`
	KafkaMixedVersion       bool                             `json:"kafka_mixed_version"`
	KafkaObservedBrokers    int                              `json:"kafka_observed_brokers"`
	KafkaCapabilityProbedAt *time.Time                       `json:"kafka_capability_probed_at,omitempty"`
	KafkaCapabilityStale    bool                             `json:"kafka_capability_stale"`
	KafkaCapabilitySource   string                           `json:"kafka_capability_source,omitempty"`
	ClientID                string                           `json:"client_id,omitempty"`
	RackID                  string                           `json:"rack_id,omitempty"`
	MetadataRefreshMS       int64                            `json:"metadata_refresh_ms,omitempty"`
	MetadataRetryMax        int                              `json:"metadata_retry_max,omitempty"`
	MetadataBackoffMS       int64                            `json:"metadata_backoff_ms,omitempty"`
	DialTimeoutMS           int64                            `json:"dial_timeout_ms,omitempty"`
	ReadTimeoutMS           int64                            `json:"read_timeout_ms,omitempty"`
	WriteTimeoutMS          int64                            `json:"write_timeout_ms,omitempty"`
	ProduceRequiredAcks     string                           `json:"produce_required_acks,omitempty"`
	ProduceIdempotence      string                           `json:"produce_idempotence,omitempty"`
	ProduceRetryMax         int                              `json:"produce_retry_max,omitempty"`
	ProduceRetryBackoffMS   int64                            `json:"produce_retry_backoff_ms,omitempty"`
	ProduceCompression      string                           `json:"produce_compression,omitempty"`
	ProducePartitioner      string                           `json:"produce_partitioner,omitempty"`
	ProduceMaxRecordBytes   int                              `json:"produce_max_record_bytes,omitempty"`
	ProduceMaxRequestBytes  int                              `json:"produce_max_request_bytes,omitempty"`
	PlatformEndpoints       []storage.PlatformEndpointExport `json:"platform_endpoints,omitempty"`
	Description             string                           `json:"description,omitempty"`
	ReadOnly                bool                             `json:"readonly"`
	Enabled                 bool                             `json:"enabled"`
	Active                  bool                             `json:"active"`
	CreatedAt               time.Time                        `json:"created_at,omitempty"`
	UpdatedAt               time.Time                        `json:"updated_at,omitempty"`
}

type CapabilityState struct {
	CanRead           bool   `json:"can_read"`
	CanWrite          bool   `json:"can_write"`
	CanManageClusters bool   `json:"can_manage_clusters"`
	CanViewAudit      bool   `json:"can_view_audit"`
	WriteReason       string `json:"write_reason"`
}

type NavigationItem struct {
	Group  string `json:"group"`
	Key    string `json:"key"`
	Label  string `json:"label"`
	Active bool   `json:"active"`
}

type Metric struct {
	Label  string `json:"label"`
	Value  string `json:"value"`
	Detail string `json:"detail"`
}

type TopicRow struct {
	Name              string `json:"name"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replication_factor"`
	Internal          bool   `json:"internal"`
	CleanupPolicy     string `json:"cleanup_policy"`
	Retention         string `json:"retention"`
}

type TopicDetailRow struct {
	Name          string            `json:"name"`
	Internal      bool              `json:"internal"`
	Partitions    []PartitionRow    `json:"partitions"`
	Configs       map[string]string `json:"configs"`
	ConfigEntries []TopicConfigRow  `json:"config_entries"`
}

type PartitionRow struct {
	ID              int32   `json:"id"`
	Leader          int32   `json:"leader"`
	LeaderEpoch     int32   `json:"leader_epoch"`
	Replicas        []int32 `json:"replicas"`
	ISR             []int32 `json:"isr"`
	OfflineReplicas []int32 `json:"offline_replicas"`
	Oldest          int64   `json:"oldest"`
	Newest          int64   `json:"newest"`
}

type TopicConfigRow struct {
	Name      string `json:"name"`
	Value     string `json:"value,omitempty"`
	Source    string `json:"source"`
	ReadOnly  bool   `json:"readonly"`
	Default   bool   `json:"default"`
	Sensitive bool   `json:"sensitive"`
}

type ConsumerGroupRow struct {
	GroupID      string `json:"group_id"`
	State        string `json:"state"`
	ProtocolType string `json:"protocol_type"`
	Protocol     string `json:"protocol"`
	Members      int    `json:"members"`
	LagAvailable bool   `json:"lag_available"`
	OffsetCount  int    `json:"offset_count"`
	TotalLag     int64  `json:"total_lag"`
}

type GroupOffsetRow struct {
	GroupID      string `json:"group_id"`
	Topic        string `json:"topic"`
	Partition    int32  `json:"partition"`
	Current      int64  `json:"current"`
	LogEnd       int64  `json:"log_end"`
	Lag          int64  `json:"lag"`
	Metadata     string `json:"metadata,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

type DurableOperationResponse struct {
	Operation DurableOperationRow `json:"operation"`
	Created   bool                `json:"created"`
}

type OperationsResponse struct {
	ServerTime    time.Time             `json:"server_time"`
	Operations    []DurableOperationRow `json:"operations"`
	Total         int                   `json:"total"`
	NextPageToken string                `json:"next_page_token,omitempty"`
}

type DurableOperationRow struct {
	ID              string    `json:"id"`
	IdempotencyKey  string    `json:"idempotency_key,omitempty"`
	PrincipalSource string    `json:"principal_source"`
	PrincipalID     string    `json:"principal_id"`
	RequestID       string    `json:"request_id,omitempty"`
	ClusterID       string    `json:"cluster_id"`
	ClusterName     string    `json:"cluster_name"`
	Operation       string    `json:"operation"`
	Status          string    `json:"status"`
	TargetJSON      string    `json:"target_json"`
	ResultJSON      string    `json:"result_json"`
	ErrorMessage    string    `json:"error_message,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
	StartedAt       time.Time `json:"started_at,omitempty"`
	CompletedAt     time.Time `json:"completed_at,omitempty"`
}

type AuditEventRow struct {
	ID                int64  `json:"id"`
	Time              string `json:"time"`
	Cluster           string `json:"cluster"`
	Operation         string `json:"operation"`
	Target            string `json:"target"`
	Result            string `json:"result"`
	Principal         string `json:"principal,omitempty"`
	PrincipalSource   string `json:"principal_source,omitempty"`
	PrincipalID       string `json:"principal_id,omitempty"`
	PrincipalUsername string `json:"principal_username,omitempty"`
	PrincipalEmail    string `json:"principal_email,omitempty"`
	SessionID         string `json:"session_id,omitempty"`
	RequestID         string `json:"request_id,omitempty"`
	RemoteAddress     string `json:"remote_address,omitempty"`
	EffectiveGroupID  string `json:"effective_group_id,omitempty"`
	Capability        string `json:"capability,omitempty"`
	DecisionCode      string `json:"decision_code,omitempty"`
	DecisionReason    string `json:"decision_reason,omitempty"`
	ErrorMessage      string `json:"error_message,omitempty"`
}

type APIStrategy struct {
	Mode      string   `json:"mode"`
	Primary   string   `json:"primary"`
	Browser   string   `json:"browser"`
	Streaming []string `json:"streaming"`
	Notes     []string `json:"notes"`
}
