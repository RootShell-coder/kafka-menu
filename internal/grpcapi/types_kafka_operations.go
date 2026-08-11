package grpcapi

import "time"

type KafkaAPIVersion struct {
	BrokerID   int32
	APIKey     int32
	APIName    string
	MinVersion int32
	MaxVersion int32
}

type ListBrokerStorageRequest struct {
	Cluster   ClusterRef
	Page      PageRequest
	BrokerIDs []int32
}

type ListBrokerStorageResponse struct {
	Replicas []BrokerStorageReplica
	Page     PageResponse
}

type BrokerStorageReplica struct {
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

type ListBrokerConfigsRequest struct {
	Cluster   ClusterRef
	Page      PageRequest
	BrokerIDs []int32
}
type ListBrokerConfigsResponse struct {
	Configs []BrokerConfig
	Page    PageResponse
}
type BrokerConfig struct {
	BrokerID      int32
	Name          string
	Value         string
	Source        string
	ReadOnly      bool
	Default       bool
	Sensitive     bool
	Type          int32
	Documentation string
	Synonyms      []BrokerConfigSynonym
}
type BrokerConfigSynonym struct {
	Name   string
	Value  string
	Source string
}

type PreviewAlterBrokerConfigsRequest struct {
	Cluster   ClusterRef
	BrokerIDs []int32
	Set       map[string]string
	Delete    []string
}

type ApplyAlterBrokerConfigsRequest struct {
	Cluster        ClusterRef
	BrokerIDs      []int32
	Set            map[string]string
	Delete         []string
	IdempotencyKey string
}

type ProduceMessageRequest struct {
	Cluster        ClusterRef
	Topic          string
	Key            []byte
	Value          []byte
	Headers        []MessageHeader
	Partition      *int32
	Timestamp      time.Time
	IdempotencyKey string
}

type ProduceMessageBatchRequest struct {
	Cluster        ClusterRef
	Messages       []ProduceMessageInput
	IdempotencyKey string
}

type ProduceMessageInput struct {
	Topic     string
	Key       []byte
	Value     []byte
	Headers   []MessageHeader
	Partition *int32
	Timestamp time.Time
}

type MessageHeader struct {
	Key   string
	Value []byte
}

type PreviewDeleteRecordsRequest struct {
	Cluster    ClusterRef
	Topic      string
	Partitions []DeleteRecordsPartition
}

type ApplyDeleteRecordsRequest struct {
	Cluster        ClusterRef
	PreviewToken   string
	ConfirmTopic   string
	IdempotencyKey string
}

type DeleteRecordsPartition struct {
	Partition    int32
	BeforeOffset int64
}

type DeleteRecordsBoundary struct {
	Partition     int32
	CurrentOldest int64
	LogEnd        int64
	BeforeOffset  int64
}

type DeleteRecordsResponse struct {
	Result       OperationResult
	Topic        string
	Partitions   []DeleteRecordsBoundary
	PreviewToken string
	ExpiresAt    time.Time
}

type PreviewCreateTopicRequest struct {
	Cluster           ClusterRef
	Name              string
	Partitions        int32
	ReplicationFactor int32
	Configs           map[string]string
}

type ApplyCreateTopicRequest struct {
	PreviewCreateTopicRequest
	IdempotencyKey string
}
type DeleteTopicRequest struct {
	Cluster        ClusterRef
	Name           string
	Confirmation   string
	IdempotencyKey string
}

type PreviewCreatePartitionsRequest struct {
	Cluster         ClusterRef
	Name            string
	TotalPartitions int32
}

type ApplyCreatePartitionsRequest struct {
	PreviewCreatePartitionsRequest
	IdempotencyKey string
}
type PreviewAlterTopicConfigsRequest struct {
	Cluster ClusterRef
	Name    string
	Set     map[string]string
	Delete  []string
}
type ApplyAlterTopicConfigsRequest struct {
	PreviewAlterTopicConfigsRequest
	IdempotencyKey string
}

type ACLBinding struct {
	ResourceType   string
	ResourceName   string
	PatternType    string
	Principal      string
	Host           string
	Operation      string
	PermissionType string
}
type ListACLsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListACLsResponse struct {
	ACLs []ACLBinding
	Page PageResponse
}

type ApplyCreateACLsRequest struct {
	Cluster        ClusterRef
	Bindings       []ACLBinding
	IdempotencyKey string
}

type PreviewDeleteACLRequest struct {
	Cluster ClusterRef
	Binding ACLBinding
}

type ApplyDeleteACLRequest struct {
	Cluster        ClusterRef
	PreviewToken   string
	Confirmation   string
	IdempotencyKey string
}

type DeleteACLResponse struct {
	Result       OperationResult
	Matches      []ACLBinding
	Deleted      int32
	PreviewToken string
	ExpiresAt    time.Time
}

type ClientQuotaEntityComponent struct {
	Type  string
	Match string
	Name  string
}
type ClientQuota struct {
	Entity     string
	Components []ClientQuotaEntityComponent
	ConfigKey  string
	Value      float64
}
type ListClientQuotasRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListClientQuotasResponse struct {
	Quotas []ClientQuota
	Page   PageResponse
}

type PreviewAlterClientQuotaRequest struct {
	Cluster   ClusterRef
	Entity    []ClientQuotaEntityComponent
	ConfigKey string
	Value     float64
	Remove    bool
}
type ApplyAlterClientQuotaRequest struct {
	PreviewAlterClientQuotaRequest
	IdempotencyKey string
}

type UpsertSCRAMCredentialRequest struct {
	Cluster        ClusterRef
	User           string
	Mechanism      string
	Iterations     int32
	Password       []byte
	IdempotencyKey string
}
type SCRAMCredential struct {
	User, Mechanism string
	Iterations      int32
	ErrorMessage    string
}
type ListSCRAMCredentialsRequest struct {
	Cluster ClusterRef
	Page    PageRequest
}
type ListSCRAMCredentialsResponse struct {
	Credentials []SCRAMCredential
	Page        PageResponse
}

type DeleteSCRAMCredentialRequest struct {
	Cluster        ClusterRef
	User           string
	Mechanism      string
	Confirmation   string
	IdempotencyKey string
}
type OperationResult struct {
	Operation string
	Status    string
	Targets   []OperationTargetResult
}
type OperationTargetResult struct {
	Type      string
	Name      string
	Topic     string
	Partition *int32
	Status    string
	Error     *OperationError
}
type OperationError struct {
	Code           string
	Message        string
	Retriable      bool
	OutcomeUnknown bool
}
