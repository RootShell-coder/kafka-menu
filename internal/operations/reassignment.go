package operations

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

const (
	OperationReassignmentAlter     = "partition_reassignment.alter"
	OperationReassignmentCancel    = "partition_reassignment.cancel"
	OperationPreferredLeader       = "broker.elect_leader"
	OperationUncleanLeader         = "broker.elect_unclean_leader"
	OperationClusterFeatures       = "cluster.update_features"
	OperationConsumerOffsetReset   = "consumer_group.offset_reset"
	OperationConsumerOffsetDelete  = "consumer_group.offset_delete"
	OperationConsumerGroupDelete   = "consumer_group.delete"
	OperationConsumerRemoveMembers = "consumer_group.remove_member"
	OperationBrokerConfig          = "broker.alter_config"
	OperationTopicCreate           = "topic.create"
	OperationTopicDelete           = "topic.delete"
	OperationTopicPartitions       = "topic.create_partitions"
	OperationTopicConfig           = "topic.alter_config"
	OperationQuotaAlter            = "quota.alter"
	OperationACLCreate             = "acl.create"
	OperationACLDelete             = "acl.delete"
	OperationSCRAMUpsert           = "scram.upsert"
	OperationSCRAMDelete           = "scram.delete"
	OperationDeleteRecords         = "topic.delete_records"
	OperationMessageProduce        = "message.produce"
	OperationMessageProduceBatch   = "message.produce_batch"
)

type OperationStore interface {
	CreateOperation(context.Context, storage.OperationRecord) (storage.OperationRecord, bool, error)
	GetOperation(context.Context, string) (storage.OperationRecord, error)
	ListRecoverableOperations(context.Context, int) ([]storage.OperationRecord, error)
	UpdateOperation(context.Context, string, storage.OperationStatus, string, string) (storage.OperationRecord, error)
}

type ClusterStore interface {
	GetCluster(context.Context, string) (storage.Cluster, error)
}

type ReassignmentOperator interface {
	PlanPartitionReassignment(context.Context, kafka.ClusterConfig, kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error)
	AlterPartitionReassignments(context.Context, kafka.ClusterConfig, kafka.AlterPartitionReassignmentsRequest) (kafka.OperationResult, error)
	CancelPartitionReassignments(context.Context, kafka.ClusterConfig, kafka.CancelPartitionReassignmentsRequest) (kafka.OperationResult, error)
	ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error)
	DescribeTopics(context.Context, kafka.ClusterConfig, []string) ([]kafka.TopicDetail, error)
	ElectPreferredLeaders(context.Context, kafka.ClusterConfig, kafka.ElectPreferredLeadersRequest) (kafka.OperationResult, error)
	ElectUncleanLeaders(context.Context, kafka.ClusterConfig, kafka.ElectUncleanLeadersRequest) (kafka.OperationResult, error)
	PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error)
	UpdateClusterFeatures(context.Context, kafka.ClusterConfig, kafka.UpdateClusterFeaturesRequest) (kafka.OperationResult, error)
	ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error)
	ResetConsumerGroupOffsets(context.Context, kafka.ClusterConfig, kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error)
	DeleteConsumerGroupOffset(context.Context, kafka.ClusterConfig, kafka.DeleteConsumerGroupOffsetRequest) (kafka.OperationResult, error)
	DeleteConsumerGroup(context.Context, kafka.ClusterConfig, kafka.DeleteConsumerGroupRequest) (kafka.OperationResult, error)
	RemoveConsumerGroupMembers(context.Context, kafka.ClusterConfig, kafka.RemoveConsumerGroupMembersRequest) (kafka.OperationResult, error)
	AlterBrokerConfigs(context.Context, kafka.ClusterConfig, kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error)
	CreateTopic(context.Context, kafka.ClusterConfig, kafka.CreateTopicRequest) (kafka.OperationResult, error)
	DeleteTopic(context.Context, kafka.ClusterConfig, kafka.DeleteTopicRequest) (kafka.OperationResult, error)
	CreatePartitions(context.Context, kafka.ClusterConfig, kafka.CreatePartitionsRequest) (kafka.OperationResult, error)
	AlterTopicConfigs(context.Context, kafka.ClusterConfig, kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error)
	AlterClientQuota(context.Context, kafka.ClusterConfig, kafka.AlterClientQuotaRequest) (kafka.OperationResult, error)
	ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error)
	CreateACLBatch(context.Context, kafka.ClusterConfig, kafka.CreateACLBatchRequest) (kafka.OperationResult, error)
	DeleteACL(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest) (kafka.DeleteACLResult, error)
	ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error)
	UpsertSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error)
	DeleteSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error)
	ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error)
	DeleteRecords(context.Context, kafka.ClusterConfig, kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error)
	ProduceMessage(context.Context, kafka.ClusterConfig, kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error)
	ProduceMessageBatch(context.Context, kafka.ClusterConfig, kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error)
	ListConsumerGroupOffsets(context.Context, kafka.ClusterConfig, string) ([]kafka.GroupOffsetSummary, error)
	ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error)
	DescribeConsumerGroup(context.Context, kafka.ClusterConfig, string) (kafka.ConsumerGroupDetail, error)
}

type AuditStore interface {
	RecordAuditEvent(context.Context, storage.AuditEvent) (int64, error)
}

type ReassignmentManagerOptions struct {
	Operations        OperationStore
	Clusters          ClusterStore
	Kafka             ReassignmentOperator
	Audit             AuditStore
	KafkaTimeout      time.Duration
	PollInterval      time.Duration
	DisableBackground bool
	Logger            *slog.Logger
}

type ReassignmentManager struct {
	operations OperationStore
	clusters   ClusterStore
	kafka      ReassignmentOperator
	audit      AuditStore
	timeout    time.Duration
	interval   time.Duration
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	logger     *slog.Logger
}

type RequestIdentity struct {
	PrincipalSource string
	PrincipalID     string
	RequestID       string
	ClusterID       string
	ClusterName     string
	IdempotencyKey  string
}

type reassignmentTarget struct {
	Kind           string                                  `json:"kind"`
	Topic          string                                  `json:"topic"`
	Changes        []kafka.PartitionReassignmentPlanChange `json:"changes,omitempty"`
	Partitions     []int32                                 `json:"partitions,omitempty"`
	FeaturePlan    *kafka.ClusterFeatureUpdatePlan         `json:"feature_plan,omitempty"`
	ConsumerGroup  string                                  `json:"consumer_group,omitempty"`
	ConsumerTopic  string                                  `json:"consumer_topic,omitempty"`
	ResetRequest   *kafka.ResetConsumerGroupOffsetsRequest `json:"reset_request,omitempty"`
	ResetOffsets   []kafka.ConsumerGroupOffsetReset        `json:"reset_offsets,omitempty"`
	GroupInstances []string                                `json:"group_instances,omitempty"`
}

type brokerConfigTarget struct {
	Kind       string   `json:"kind"`
	BrokerIDs  []int32  `json:"broker_ids"`
	SetKeys    []string `json:"set_keys,omitempty"`
	DeleteKeys []string `json:"delete_keys,omitempty"`
}

type topicMutationTarget struct {
	Kind              string   `json:"kind"`
	Topic             string   `json:"topic"`
	Partitions        int32    `json:"partitions,omitempty"`
	ReplicationFactor int16    `json:"replication_factor,omitempty"`
	SetKeys           []string `json:"set_keys,omitempty"`
	DeleteKeys        []string `json:"delete_keys,omitempty"`
}

type quotaEntityTarget struct {
	Type  string `json:"type"`
	Match string `json:"match"`
	Name  string `json:"name,omitempty"`
}

type quotaMutationTarget struct {
	Kind      string              `json:"kind"`
	Entity    []quotaEntityTarget `json:"entity"`
	ConfigKey string              `json:"config_key"`
	Value     float64             `json:"value,omitempty"`
	Remove    bool                `json:"remove"`
}

type aclMutationTarget struct {
	Kind     string             `json:"kind"`
	Filter   *kafka.ACLBinding  `json:"filter,omitempty"`
	Bindings []kafka.ACLBinding `json:"bindings"`
}

type scramMutationTarget struct {
	Kind       string `json:"kind"`
	User       string `json:"user"`
	Mechanism  string `json:"mechanism"`
	Iterations int32  `json:"iterations,omitempty"`
}

type deleteRecordsTarget struct {
	Kind       string                                `json:"kind"`
	Topic      string                                `json:"topic"`
	Partitions []kafka.DeleteRecordsPartitionRequest `json:"partitions"`
}

type produceMessageTarget struct {
	Topic       string   `json:"topic"`
	Partition   int32    `json:"partition"`
	KeyBytes    int      `json:"key_bytes"`
	ValueBytes  int      `json:"value_bytes"`
	HeaderBytes int      `json:"header_bytes"`
	HeaderKeys  []string `json:"header_keys,omitempty"`
	Timestamp   string   `json:"timestamp,omitempty"`
}

type produceMutationTarget struct {
	Kind     string                 `json:"kind"`
	Messages []produceMessageTarget `json:"messages"`
}

func NewReassignmentManager(options ReassignmentManagerOptions) (*ReassignmentManager, error) {
	if options.Operations == nil || options.Clusters == nil || options.Kafka == nil {
		return nil, fmt.Errorf("operation store, cluster store and Kafka operator are required")
	}
	if options.KafkaTimeout <= 0 {
		options.KafkaTimeout = 30 * time.Second
	}
	if options.PollInterval <= 0 {
		options.PollInterval = 5 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	manager := &ReassignmentManager{operations: options.Operations, clusters: options.Clusters, kafka: options.Kafka, audit: options.Audit, timeout: options.KafkaTimeout, interval: options.PollInterval, ctx: ctx, cancel: cancel, logger: options.Logger}
	if !options.DisableBackground {
		manager.wg.Add(1)
		go manager.run()
	}
	return manager, nil
}

func (m *ReassignmentManager) Close() {
	if m == nil {
		return
	}
	m.cancel()
	m.wg.Wait()
}

func (m *ReassignmentManager) updateOperation(record storage.OperationRecord, status storage.OperationStatus, resultJSON, errorMessage, action string) (storage.OperationRecord, error) {
	ctx, cancel := context.WithTimeout(m.ctx, m.timeout)
	defer cancel()
	updated, err := m.operations.UpdateOperation(ctx, record.ID, status, resultJSON, errorMessage)
	if err != nil {
		m.logPersistenceError(action, record, err)
		return record, err
	}
	return updated, nil
}

func (m *ReassignmentManager) logPersistenceError(action string, record storage.OperationRecord, err error) {
	if m.logger == nil || err == nil {
		return
	}
	m.logger.ErrorContext(m.ctx, "durable operation persistence failed",
		"action", action,
		"operation", record.Operation,
		"operation_id", record.ID,
		"cluster_id", record.ClusterID,
		"principal_source", record.PrincipalSource,
		"principal_id", record.PrincipalID,
		"error", err,
	)
}

func durableStatusFromResult(status kafka.OperationStatus) storage.OperationStatus {
	switch status {
	case kafka.OperationStatusSucceeded:
		return storage.OperationSucceeded
	case kafka.OperationStatusFailed:
		return storage.OperationFailed
	case kafka.OperationStatusPartial:
		return storage.OperationPartial
	case kafka.OperationStatusOutcomeUnknown:
		return storage.OperationOutcomeUnknown
	default:
		return storage.OperationSubmitted
	}
}

func (m *ReassignmentManager) transition(record storage.OperationRecord, status storage.OperationStatus, resultJSON, errorMessage string) {
	_, _ = m.operations.UpdateOperation(m.ctx, record.ID, status, resultJSON, errorMessage)
}

func (m *ReassignmentManager) transitionAndAudit(record storage.OperationRecord, status storage.OperationStatus, resultJSON, errorMessage string) {
	updated, err := m.operations.UpdateOperation(m.ctx, record.ID, status, resultJSON, errorMessage)
	if err != nil || m.audit == nil {
		return
	}
	_, _ = m.audit.RecordAuditEvent(m.ctx, storage.AuditEvent{
		Timestamp: time.Now().UTC(), PrincipalSource: record.PrincipalSource, PrincipalID: record.PrincipalID,
		RequestID: record.RequestID, ClusterID: record.ClusterID, ClusterName: record.ClusterName,
		Operation: record.Operation + ".reconciled", TargetType: "operation", TargetName: record.ID,
		RequestJSON: updated.TargetJSON, Success: status == storage.OperationSucceeded || status == storage.OperationReconciled,
		ErrorMessage: errorMessage,
	})
}

func (m *ReassignmentManager) clusterConfig(ctx context.Context, id string) (kafka.ClusterConfig, error) {
	cluster, err := m.clusters.GetCluster(ctx, id)
	if err != nil {
		return kafka.ClusterConfig{}, err
	}
	config, err := kafka.ConfigFromStoredClusterChecked(cluster, m.timeout)
	if err != nil {
		return kafka.ClusterConfig{}, fmt.Errorf("cluster %s configuration: %w", id, err)
	}
	return config, nil
}

func (m *ReassignmentManager) reconcileClusterConfig(ctx context.Context, record storage.OperationRecord) (kafka.ClusterConfig, bool) {
	cfg, err := m.clusterConfig(ctx, record.ClusterID)
	if err == nil {
		return cfg, true
	}
	if errors.Is(err, storage.ErrNotFound) {
		m.transitionAndAudit(record, storage.OperationFailed, "", "cluster no longer exists; operation cannot be reconciled")
	}
	return kafka.ClusterConfig{}, false
}

func newOperationID() string {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return fmt.Sprintf("op-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(bytes)
}

func sanitizedError(err error) string {
	if err == nil {
		return ""
	}
	if details, ok := kafka.ErrorDetails(err); ok {
		return string(details.Code)
	}
	return "kafka_operation_failed"
}

func marshalJSON(value any) string { body, _ := json.Marshal(value); return string(body) }
