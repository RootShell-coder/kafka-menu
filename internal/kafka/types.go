package kafka

import "time"

type ACLBinding struct {
	ResourceType   string
	ResourceName   string
	PatternType    string
	Principal      string
	Host           string
	Operation      string
	PermissionType string
}

type CreateACLRequest struct {
	Binding ACLBinding
}

type CreateACLBatchRequest struct {
	Bindings []ACLBinding
}

type DeleteACLRequest struct {
	Binding      ACLBinding
	ValidateOnly bool
}

type DeleteACLResult struct {
	Operation OperationResult
	Deleted   int
	Matches   []ACLBinding
}

type ClientQuota struct {
	Entity     string
	Components []ClientQuotaEntityComponent
	ConfigKey  string
	Value      float64
}

type AlterClientQuotaRequest struct {
	Entity       []ClientQuotaEntityComponent
	ConfigKey    string
	Value        float64
	Remove       bool
	ValidateOnly bool
}

type ClientQuotaEntityComponent struct {
	Type  string
	Match string
	Name  string
}

type SCRAMCredential struct {
	User         string
	Mechanism    string
	Iterations   int32
	ErrorMessage string
}

type UpsertSCRAMCredentialRequest struct {
	User       string
	Mechanism  string
	Iterations int32
	Password   []byte
}

type DeleteSCRAMCredentialRequest struct {
	User      string
	Mechanism string
}

type PartitionReassignment struct {
	Topic             string
	Partition         int32
	Replicas          []int32
	AddingReplicas    []int32
	RemovingReplicas  []int32
	ProgressAvailable bool
	ProgressPercent   int32
	CopiedBytes       int64
	EstimatedBytes    int64
	ProgressUpdatedAt time.Time
}

type PartitionReassignmentRequest struct {
	Topic   string
	Changes []PartitionReassignmentChange
}

type PartitionReassignmentChange struct {
	Partition       int32
	CurrentReplicas []int32
	TargetReplicas  []int32
}

type PartitionReassignmentPlan struct {
	Topic   string
	Changes []PartitionReassignmentPlanChange
}

type PartitionReassignmentPlanChange struct {
	Partition        int32
	CurrentReplicas  []int32
	TargetReplicas   []int32
	AddingReplicas   []int32
	RemovingReplicas []int32
}

type AlterPartitionReassignmentsRequest struct {
	Plan PartitionReassignmentPlan
}

type CancelPartitionReassignmentsRequest struct {
	Topic      string
	Partitions []int32
}

type BrokerConfig struct {
	BrokerID      int32
	Name          string
	Value         string
	Source        string
	ReadOnly      bool
	Default       bool
	Sensitive     bool
	Type          int8
	Documentation string
	Synonyms      []BrokerConfigSynonym
}

type BrokerConfigSynonym struct {
	Name   string
	Value  string
	Source string
}

type ListBrokerConfigsRequest struct {
	BrokerIDs []int32
	Filter    string
	Offset    int
	Limit     int
}

type BrokerConfigPage struct {
	Configs    []BrokerConfig
	Total      int
	NextOffset int
}

type BrokerLogDirectoryReplica struct {
	BrokerID    int32
	Path        string
	Topic       string
	Partition   int32
	SizeBytes   int64
	OffsetLag   int64
	Temporary   bool
	TotalBytes  int64
	UsableBytes int64
}

type ListBrokerLogDirectoriesRequest struct {
	BrokerIDs []int32
	Offset    int
	Limit     int
}

type BrokerLogDirectoryPage struct {
	Replicas   []BrokerLogDirectoryReplica
	Total      int
	NextOffset int
}

type AlterBrokerConfigsRequest struct {
	BrokerIDs    []int32
	Set          map[string]string
	Delete       []string
	ValidateOnly bool
}

type ElectPreferredLeadersRequest struct {
	Topic      string
	Partitions []int32
}

type ElectUncleanLeadersRequest struct {
	Topic      string
	Partitions []int32
}

type TopicConfig struct {
	Name      string
	Value     string
	Source    string
	ReadOnly  bool
	Default   bool
	Sensitive bool
}

type TopicSummary struct {
	Name              string
	PartitionCount    int
	ReplicationFactor int
	Internal          bool
	Configs           map[string]string
}

type PartitionDetail struct {
	ID              int32
	Leader          int32
	LeaderEpoch     int32
	Replicas        []int32
	ISR             []int32
	OfflineReplicas []int32
	Oldest          int64
	Newest          int64
}

type TopicDetail struct {
	Name          string
	Internal      bool
	Partitions    []PartitionDetail
	Configs       map[string]string
	ConfigEntries []TopicConfig
}

type ConsumerGroupSummary struct {
	GroupID      string
	State        string
	ProtocolType string
	Protocol     string
	Members      int
}

type ConsumerGroupDetail struct {
	ConsumerGroupSummary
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

type GroupOffsetSummary struct {
	GroupID      string
	Topic        string
	Partition    int32
	Current      int64
	LogEnd       int64
	Lag          int64
	Metadata     string
	ErrorMessage string
}

type ConsumerGroupLagSummary struct {
	GroupID     string
	Available   bool
	OffsetCount int
	TotalLag    int64
	ErrorCount  int
}

type DeleteConsumerGroupOffsetRequest struct {
	GroupID   string
	Topic     string
	Partition int32
}

type DeleteConsumerGroupRequest struct {
	GroupID string
}

type RemoveConsumerGroupMembersRequest struct {
	GroupID          string
	GroupInstanceIDs []string
}

type CreateTopicRequest struct {
	Name              string
	Partitions        int32
	ReplicationFactor int16
	ValidateOnly      bool
	Configs           map[string]string
}

type CreatePartitionsRequest struct {
	Name            string
	TotalPartitions int32
	ValidateOnly    bool
}

type DeleteTopicRequest struct {
	Name string
}

type AlterTopicConfigsRequest struct {
	Name         string
	Configs      map[string]string
	DeleteKeys   []string
	ValidateOnly bool
}

type OffsetResetMode string

const (
	OffsetResetEarliest  OffsetResetMode = "earliest"
	OffsetResetLatest    OffsetResetMode = "latest"
	OffsetResetSpecific  OffsetResetMode = "specific"
	OffsetResetTimestamp OffsetResetMode = "timestamp"
)

type ResetConsumerGroupOffsetsRequest struct {
	GroupID     string
	Topic       string
	Partitions  []int32
	Mode        OffsetResetMode
	Offset      int64
	Timestamp   time.Time
	PreviewOnly bool
}

type ConsumerGroupOffsetReset struct {
	GroupID     string
	Topic       string
	Partition   int32
	Current     int64
	LogEnd      int64
	NewOffset   int64
	Timestamp   time.Time
	LeaderEpoch int32
}

type ResetConsumerGroupOffsetsResult struct {
	Operation   OperationResult
	GroupID     string
	Mode        OffsetResetMode
	PreviewOnly bool
	Offsets     []ConsumerGroupOffsetReset
}

type OffsetLookupResult struct {
	Offset      int64
	Timestamp   int64
	LeaderEpoch int32
}

type ClusterInfo struct {
	ClusterName  string
	ControllerID int32
	Brokers      []Broker
	Topics       []TopicSummary
	Groups       []ConsumerGroupSummary
}

type Overview struct {
	ClusterName    string
	ControllerID   int32
	BrokerCount    int
	TopicCount     int
	PartitionCount int
	GroupCount     int
}

type AdminCloser interface {
	Close() error
}

type ClusterReader interface {
	DescribeCluster() ([]Broker, int32, error)
	ListAPIVersions() ([]APIVersion, error)
	ListClusterFeatureLevels() (ClusterFeatureLevels, error)
}

type BrokerAdmin interface {
	ListBrokerConfigs() ([]BrokerConfig, error)
	DescribeBrokerLogDirectories([]int32) ([]BrokerLogDirectoryReplica, error)
	AlterBrokerConfig(int32, map[string]string, []string, bool) error
	ElectPreferredLeaders(ElectPreferredLeadersRequest) error
	ElectUncleanLeaders(ElectUncleanLeadersRequest) error
	UpdateClusterFeatures([]ClusterFeatureUpdate) ([]ClusterFeatureUpdateResult, error)
}

type TopicAdmin interface {
	ListTopics() ([]TopicSummary, error)
	DescribeTopics([]string) ([]TopicDetail, error)
	CreateTopic(CreateTopicRequest) error
	CreatePartitions(CreatePartitionsRequest) error
	DeleteTopic(DeleteTopicRequest) error
	AlterTopicConfigs(AlterTopicConfigsRequest) error
	DeleteRecords(DeleteRecordsRequest) error
}

type ConsumerGroupAdmin interface {
	ListConsumerGroups() ([]ConsumerGroupSummary, error)
	DescribeConsumerGroup(string) (ConsumerGroupDetail, error)
	ListConsumerGroupOffsets(string) ([]GroupOffsetSummary, error)
	ListConsumerGroupOffsetsBatch([]string) (map[string][]GroupOffsetSummary, error)
	DeleteConsumerGroupOffset(DeleteConsumerGroupOffsetRequest) error
	ListOffsets(map[string]map[int32]int64) (map[string]map[int32]OffsetLookupResult, error)
	AlterConsumerGroupOffsets(string, []ConsumerGroupOffsetReset) error
	DeleteConsumerGroup(DeleteConsumerGroupRequest) error
	RemoveConsumerGroupMembers(RemoveConsumerGroupMembersRequest) error
}

type ACLAdmin interface {
	ListACLs() ([]ACLBinding, error)
	CreateACL(CreateACLRequest) error
	CreateACLBatch(CreateACLBatchRequest) error
	DeleteACL(DeleteACLRequest) (DeleteACLResult, error)
}

type QuotaAdmin interface {
	ListClientQuotas() ([]ClientQuota, error)
	AlterClientQuota(AlterClientQuotaRequest) error
}

type SCRAMAdmin interface {
	ListSCRAMCredentials() ([]SCRAMCredential, error)
	UpsertSCRAMCredential(UpsertSCRAMCredentialRequest) error
	DeleteSCRAMCredential(DeleteSCRAMCredentialRequest) error
}

type ReassignmentAdmin interface {
	ListPartitionReassignments() ([]PartitionReassignment, error)
	AlterPartitionReassignments(AlterPartitionReassignmentsRequest) error
	CancelPartitionReassignments(CancelPartitionReassignmentsRequest) error
}

// AdminClient is the factory-owned aggregate used to share one Sarama client
// lifetime while resource services depend on the narrow interfaces above.
type AdminClient interface {
	AdminCloser
	ClusterReader
	BrokerAdmin
	TopicAdmin
	ConsumerGroupAdmin
	ACLAdmin
	QuotaAdmin
	SCRAMAdmin
	ReassignmentAdmin
}

type AdminFactory interface {
	NewAdmin(ClusterConfig) (AdminClient, error)
}

type BrokerProbeFactory interface {
	ProbeBroker(ClusterConfig, string) error
}

type CandidateSecretAdminFactory interface {
	NewAdminWithSecret(ClusterConfig, ClusterSecret) (AdminClient, error)
}
