package grpcapi

import "time"

type Cluster struct {
	ID                       string
	Name                     string
	BootstrapServers         string
	KafkaVersion             string
	KafkaCompatible          bool
	KafkaCompatibilityKnown  bool
	KafkaCompatibilityError  string
	KafkaMixedVersion        bool
	KafkaObservedBrokerCount int32
	KafkaCapabilityProbedAt  time.Time
	KafkaCapabilityStale     bool
	KafkaCapabilitySource    string
	TLSEnabled               bool
	TLSServerName            string
	TLSMinVersion            string
	SASLMechanism            string
	ClientID                 string
	RackID                   string
	MetadataRefreshMS        int64
	MetadataRetryMax         int32
	MetadataBackoffMS        int64
	DialTimeoutMS            int64
	ReadTimeoutMS            int64
	WriteTimeoutMS           int64
	ProduceRequiredAcks      string
	ProduceIdempotence       string
	ProduceRetryMax          int32
	ProduceRetryBackoffMS    int64
	ProduceCompression       string
	ProducePartitioner       string
	ProduceMaxRecordBytes    int32
	ProduceMaxRequestBytes   int32
	ReadOnly                 bool
	Enabled                  bool
}

type ListClustersRequest struct {
	Page PageRequest
}

type ListClustersResponse struct {
	Clusters               []Cluster
	Page                   PageResponse
	SupportedKafkaVersions []string
}

type GetClusterRequest struct {
	Cluster ClusterRef
}

type TestClusterRequest struct {
	Cluster ClusterRef
}

type SelectClusterRequest struct {
	Cluster ClusterRef
}

type TestClusterResponse struct {
	Success bool
	Error   string
	Overview
}

type GetOverviewRequest struct {
	Cluster ClusterRef
}

type GetClusterFeaturesRequest struct{ Cluster ClusterRef }

type GetConsumerGroupRequest struct {
	Cluster ClusterRef
	GroupID string
}
type ListConsumerGroupsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListConsumerGroupsResponse struct {
	Groups   []ConsumerGroupSummary
	Page     PageResponse
	LagError string
}
type ConsumerGroupSummary struct {
	GroupID, State, ProtocolType, Protocol string
	Members                                int32
	LagAvailable                           bool
	OffsetCount                            int32
	TotalLag                               int64
}
type ListConsumerGroupOffsetsRequest struct {
	Cluster ClusterRef
	GroupID string
	Page    PageRequest
}
type ListConsumerGroupOffsetsResponse struct {
	Offsets []ConsumerGroupOffset
	Page    PageResponse
}
type ConsumerGroupOffset struct {
	GroupID, Topic         string
	Partition              int32
	Current, LogEnd, Lag   int64
	Metadata, ErrorMessage string
}

type ConsumerGroupDetail struct {
	GroupID            string
	State              string
	ProtocolType       string
	Protocol           string
	MemberCount        int32
	CoordinatorID      int32
	CoordinatorAddress string
	Members            []ConsumerGroupMember
	MembersTruncated   bool
}

type ConsumerGroupMember struct {
	MemberID        string
	GroupInstanceID string
	ClientID        string
	ClientHost      string
	Assignments     []ConsumerGroupAssignment
}

type ConsumerGroupAssignment struct {
	Topic      string
	Partitions []int32
}

type ClusterFeatureSnapshot struct {
	BrokerCount int32
	Features    []ClusterFeature
	APIVersions []KafkaAPIVersion
}

type ClusterFeature struct {
	Name                   string
	Supported              bool
	APIKey                 int32
	APIName                string
	MinimumAPIVersion      int32
	SupportedBrokers       int32
	TotalBrokers           int32
	Reason                 string
	MinimumKafkaVersion    string
	ConfiguredKafkaVersion string
}
type ClusterFeatureLevels struct {
	Epoch    int64
	Features []ClusterFeatureLevel
}
type ClusterFeatureLevel struct {
	Name                                                   string
	SupportedMin, SupportedMax, FinalizedMin, FinalizedMax int32
	Finalized                                              bool
	BrokerCount                                            int32
}
type ClusterFeatureUpdate struct {
	Name           string
	TargetLevel    int32
	AllowDowngrade bool
}
type ClusterFeaturePlannedUpdate struct {
	Name                                                      string
	SupportedMin, SupportedMax, CurrentFinalized, TargetLevel int32
	AllowDowngrade                                            bool
}
type PreviewUpdateFeaturesRequest struct {
	Cluster ClusterRef
	Updates []ClusterFeatureUpdate
}
type ClusterFeatureUpdatePlan struct {
	Epoch        int64
	Updates      []ClusterFeaturePlannedUpdate
	PreviewToken string
	ExpiresAt    time.Time
	Confirmation string
}
type ApplyUpdateFeaturesRequest struct {
	Cluster                                    ClusterRef
	PreviewToken, Confirmation, IdempotencyKey string
}
type PreviewConsumerOffsetResetRequest struct {
	Cluster              ClusterRef
	GroupID, Topic, Mode string
	Partitions           []int32
	Offset               int64
	Timestamp            time.Time
}
type ConsumerOffsetReset struct {
	Topic                      string
	Partition                  int32
	Current, LogEnd, NewOffset int64
	Timestamp                  time.Time
}
type ConsumerOffsetResetPlan struct {
	GroupID, Mode string
	Offsets       []ConsumerOffsetReset
	PreviewToken  string
	ExpiresAt     time.Time
	Confirmation  string
}
type ApplyConsumerOffsetResetRequest struct {
	Cluster                                             ClusterRef
	GroupID, PreviewToken, Confirmation, IdempotencyKey string
}
type DeleteConsumerOffsetRequest struct {
	Cluster                      ClusterRef
	GroupID, Topic               string
	Partition                    int32
	Confirmation, IdempotencyKey string
}
type DeleteConsumerGroupRequest struct {
	Cluster                               ClusterRef
	GroupID, Confirmation, IdempotencyKey string
}
type RemoveConsumerMembersRequest struct {
	Cluster                      ClusterRef
	GroupID                      string
	GroupInstanceIDs             []string
	Confirmation, IdempotencyKey string
}
