package httpapi

import "time"

type BrokersResponse struct {
	ServerTime   time.Time   `json:"server_time"`
	ErrorMessage string      `json:"error_message,omitempty"`
	MetricsError string      `json:"metrics_error,omitempty"`
	ControllerID int32       `json:"controller_id"`
	Brokers      []BrokerRow `json:"brokers"`
	Total        int         `json:"total"`
}

type BrokerFeaturesResponse struct {
	ServerTime   time.Time            `json:"server_time"`
	ErrorMessage string               `json:"error_message,omitempty"`
	BrokerCount  int                  `json:"broker_count"`
	Features     []ClusterFeatureRow  `json:"features"`
	APIVersions  []KafkaAPIVersionRow `json:"api_versions"`
}

type ClusterFeatureRow struct {
	Name                   string `json:"name"`
	Supported              bool   `json:"supported"`
	APIKey                 int16  `json:"api_key"`
	APIName                string `json:"api_name"`
	MinimumAPIVersion      int16  `json:"minimum_api_version"`
	SupportedBrokers       int    `json:"supported_brokers"`
	TotalBrokers           int    `json:"total_brokers"`
	Reason                 string `json:"reason,omitempty"`
	MinimumKafkaVersion    string `json:"minimum_kafka_version,omitempty"`
	ConfiguredKafkaVersion string `json:"configured_kafka_version,omitempty"`
}

type ClusterFeatureLevelsResponse struct {
	ServerTime   time.Time                `json:"server_time"`
	Epoch        int64                    `json:"epoch"`
	Features     []ClusterFeatureLevelRow `json:"features"`
	Total        int                      `json:"total"`
	ErrorMessage string                   `json:"error_message,omitempty"`
}

type ClusterFeatureLevelRow struct {
	Name         string `json:"name"`
	SupportedMin int16  `json:"supported_min"`
	SupportedMax int16  `json:"supported_max"`
	FinalizedMin int16  `json:"finalized_min"`
	FinalizedMax int16  `json:"finalized_max"`
	Finalized    bool   `json:"finalized"`
	BrokerCount  int    `json:"broker_count"`
}

type ClusterFeatureUpdateRequest struct {
	Updates []ClusterFeatureUpdateInput `json:"updates"`
}

type ClusterFeatureUpdateInput struct {
	Name           string `json:"name"`
	TargetLevel    int16  `json:"target_level"`
	AllowDowngrade bool   `json:"allow_downgrade"`
}

type ClusterFeatureUpdatePreviewResponse struct {
	Epoch        int64                            `json:"epoch"`
	Updates      []ClusterFeaturePlannedUpdateRow `json:"updates"`
	PreviewToken string                           `json:"preview_token"`
	ExpiresAt    time.Time                        `json:"expires_at"`
	Confirmation string                           `json:"confirmation"`
}

type ClusterFeaturePlannedUpdateRow struct {
	Name             string `json:"name"`
	SupportedMin     int16  `json:"supported_min"`
	SupportedMax     int16  `json:"supported_max"`
	CurrentFinalized int16  `json:"current_finalized"`
	TargetLevel      int16  `json:"target_level"`
	AllowDowngrade   bool   `json:"allow_downgrade"`
}

type ClusterFeatureUpdateApplyRequest struct {
	PreviewToken string `json:"preview_token"`
	Confirmation string `json:"confirmation"`
}

type KafkaAPIVersionRow struct {
	BrokerID   int32  `json:"broker_id"`
	APIKey     int16  `json:"api_key"`
	APIName    string `json:"api_name"`
	MinVersion int16  `json:"min_version"`
	MaxVersion int16  `json:"max_version"`
}

type BrokerStorageResponse struct {
	ServerTime    time.Time                 `json:"server_time"`
	ErrorMessage  string                    `json:"error_message,omitempty"`
	Replicas      []BrokerStorageReplicaRow `json:"replicas"`
	Total         int                       `json:"total"`
	NextPageToken string                    `json:"next_page_token,omitempty"`
}

type BrokerStorageReplicaRow struct {
	BrokerID    int32  `json:"broker_id"`
	Path        string `json:"path"`
	Topic       string `json:"topic"`
	Partition   int32  `json:"partition"`
	SizeBytes   int64  `json:"size_bytes"`
	OffsetLag   int64  `json:"offset_lag"`
	Temporary   bool   `json:"temporary"`
	TotalBytes  int64  `json:"total_bytes"`
	UsableBytes int64  `json:"usable_bytes"`
}

type BrokerConfigsResponse struct {
	ServerTime    time.Time         `json:"server_time"`
	ErrorMessage  string            `json:"error_message,omitempty"`
	Configs       []BrokerConfigRow `json:"configs"`
	Total         int               `json:"total"`
	NextPageToken string            `json:"next_page_token,omitempty"`
}

type BrokerConfigRow struct {
	BrokerID      int32                    `json:"broker_id"`
	Name          string                   `json:"name"`
	Value         string                   `json:"value,omitempty"`
	Source        string                   `json:"source"`
	ReadOnly      bool                     `json:"readonly"`
	Default       bool                     `json:"default"`
	Sensitive     bool                     `json:"sensitive"`
	Type          int8                     `json:"type"`
	Documentation string                   `json:"documentation,omitempty"`
	Synonyms      []BrokerConfigSynonymRow `json:"synonyms"`
}

type BrokerConfigSynonymRow struct {
	Name   string `json:"name"`
	Value  string `json:"value,omitempty"`
	Source string `json:"source"`
}

type AlterBrokerConfigsRequest struct {
	BrokerIDs    []int32           `json:"broker_ids"`
	Set          map[string]string `json:"set"`
	Delete       []string          `json:"delete"`
	ValidateOnly bool              `json:"validate_only"`
}

type BrokerRow struct {
	ID                   int32                `json:"id"`
	Addr                 string               `json:"addr"`
	Host                 string               `json:"host"`
	Port                 string               `json:"port"`
	Rack                 string               `json:"rack,omitempty"`
	Controller           bool                 `json:"controller"`
	Connected            bool                 `json:"connected"`
	StatusStale          bool                 `json:"status_stale"`
	LatencyAvailable     bool                 `json:"latency_available"`
	LatencyMilliseconds  int64                `json:"latency_ms"`
	CheckedAt            string               `json:"checked_at,omitempty"`
	ConnectionError      string               `json:"connection_error,omitempty"`
	ResponseQueue        int                  `json:"response_queue"`
	MetricsAvailable     bool                 `json:"metrics_available"`
	MetricsCheckedAt     string               `json:"metrics_checked_at,omitempty"`
	LogDirectoryCount    int                  `json:"log_directory_count"`
	ReplicaCount         int                  `json:"replica_count"`
	LaggingReplicaCount  int                  `json:"lagging_replica_count"`
	FutureReplicaCount   int                  `json:"future_replica_count"`
	TotalOffsetLag       int64                `json:"total_offset_lag"`
	MaxOffsetLag         int64                `json:"max_offset_lag"`
	ReplicaSizeBytes     int64                `json:"replica_size_bytes"`
	TotalBytes           int64                `json:"total_bytes"`
	UsableBytes          int64                `json:"usable_bytes"`
	LeadershipAvailable  bool                 `json:"leadership_available"`
	LeaderCount          int                  `json:"leader_count"`
	PreferredLeaderCount int                  `json:"preferred_leader_count"`
	LeadershipCheckedAt  string               `json:"leadership_checked_at,omitempty"`
	APIProfile           []KafkaAPIVersionRow `json:"api_profile,omitempty"`
	APIProfileError      string               `json:"api_profile_error,omitempty"`
}
