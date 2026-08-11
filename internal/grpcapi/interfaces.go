package grpcapi

import (
	"context"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type KafkaReader interface {
	TestConnection(context.Context, kafka.ClusterConfig) (kafka.ClusterInfo, error)
	ListTopics(context.Context, kafka.ClusterConfig) ([]kafka.TopicSummary, error)
	ListAPIVersions(context.Context, kafka.ClusterConfig) ([]kafka.APIVersion, error)
	GetClusterFeatureSnapshot(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureSnapshot, error)
	ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error)
	ListBrokerLogDirectories(context.Context, kafka.ClusterConfig, kafka.ListBrokerLogDirectoriesRequest) (kafka.BrokerLogDirectoryPage, error)
	ListBrokerConfigPage(context.Context, kafka.ClusterConfig, kafka.ListBrokerConfigsRequest) (kafka.BrokerConfigPage, error)
	DescribeConsumerGroup(context.Context, kafka.ClusterConfig, string) (kafka.ConsumerGroupDetail, error)
	ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error)
	ListConsumerGroupOffsetsBatch(context.Context, kafka.ClusterConfig, []string) (map[string][]kafka.GroupOffsetSummary, error)
	ListConsumerGroupOffsets(context.Context, kafka.ClusterConfig, string) ([]kafka.GroupOffsetSummary, error)
}

type KafkaBrokerOperator interface {
	AlterBrokerConfigs(context.Context, kafka.ClusterConfig, kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error)
}

type BrokerOperationManager interface {
	SubmitBrokerConfigs(context.Context, operations.RequestIdentity, kafka.AlterBrokerConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
}

type TopicOperationManager interface {
	SubmitCreateTopic(context.Context, operations.RequestIdentity, kafka.CreateTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteTopic(context.Context, operations.RequestIdentity, kafka.DeleteTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitCreatePartitions(context.Context, operations.RequestIdentity, kafka.CreatePartitionsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitAlterTopicConfigs(context.Context, operations.RequestIdentity, kafka.AlterTopicConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
}

type QuotaOperationManager interface {
	SubmitAlterClientQuota(context.Context, operations.RequestIdentity, kafka.AlterClientQuotaRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
}

type ACLOperationManager interface {
	SubmitCreateACLs(context.Context, operations.RequestIdentity, kafka.CreateACLBatchRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteACLs(context.Context, operations.RequestIdentity, kafka.DeleteACLRequest, []kafka.ACLBinding) (storage.OperationRecord, kafka.OperationResult, bool, error)
}

type SCRAMOperationManager interface {
	SubmitUpsertSCRAM(context.Context, operations.RequestIdentity, kafka.UpsertSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
	SubmitDeleteSCRAM(context.Context, operations.RequestIdentity, kafka.DeleteSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error)
}

type DeleteRecordsOperationManager interface {
	SubmitDeleteRecords(context.Context, operations.RequestIdentity, kafka.DeleteRecordsRequest) (storage.OperationRecord, kafka.DeleteRecordsResult, bool, error)
}

type ProduceOperationManager interface {
	SubmitProduceMessage(context.Context, operations.RequestIdentity, kafka.ProduceMessageRequest) (storage.OperationRecord, kafka.ProduceMessageResult, bool, error)
	SubmitProduceMessageBatch(context.Context, operations.RequestIdentity, kafka.ProduceMessageBatchRequest) (storage.OperationRecord, kafka.ProduceMessageBatchResult, bool, error)
}

type KafkaMessageOperator interface {
	ProduceMessage(context.Context, kafka.ClusterConfig, kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error)
	ProduceMessageBatch(context.Context, kafka.ClusterConfig, kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error)
	DeleteRecords(context.Context, kafka.ClusterConfig, kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error)
}

type KafkaTopicOperator interface {
	CreateTopic(context.Context, kafka.ClusterConfig, kafka.CreateTopicRequest) (kafka.OperationResult, error)
	DeleteTopic(context.Context, kafka.ClusterConfig, kafka.DeleteTopicRequest) (kafka.OperationResult, error)
	CreatePartitions(context.Context, kafka.ClusterConfig, kafka.CreatePartitionsRequest) (kafka.OperationResult, error)
	AlterTopicConfigs(context.Context, kafka.ClusterConfig, kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error)
}

type KafkaACLOperator interface {
	ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error)
	CreateACLBatch(context.Context, kafka.ClusterConfig, kafka.CreateACLBatchRequest) (kafka.OperationResult, error)
	DeleteACL(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest) (kafka.DeleteACLResult, error)
}

type KafkaQuotaOperator interface {
	ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error)
	AlterClientQuota(context.Context, kafka.ClusterConfig, kafka.AlterClientQuotaRequest) (kafka.OperationResult, error)
}

type KafkaSCRAMOperator interface {
	ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error)
	UpsertSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error)
	DeleteSCRAMCredential(context.Context, kafka.ClusterConfig, kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error)
}

type KafkaReassignmentOperator interface {
	PlanPartitionReassignment(context.Context, kafka.ClusterConfig, kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error)
	ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error)
}

type ReassignmentOperationManager interface {
	SubmitAlter(context.Context, operations.RequestIdentity, kafka.PartitionReassignmentPlan) (storage.OperationRecord, bool, error)
	SubmitCancel(context.Context, operations.RequestIdentity, kafka.CancelPartitionReassignmentsRequest) (storage.OperationRecord, bool, error)
	SubmitPreferredLeaders(context.Context, operations.RequestIdentity, kafka.ElectPreferredLeadersRequest) (storage.OperationRecord, bool, error)
	SubmitUncleanLeaders(context.Context, operations.RequestIdentity, kafka.ElectUncleanLeadersRequest) (storage.OperationRecord, bool, error)
	SubmitClusterFeatureUpdates(context.Context, operations.RequestIdentity, kafka.ClusterFeatureUpdatePlan) (storage.OperationRecord, bool, error)
	SubmitConsumerOffsetReset(context.Context, operations.RequestIdentity, kafka.ResetConsumerGroupOffsetsRequest, kafka.ResetConsumerGroupOffsetsResult) (storage.OperationRecord, bool, error)
	SubmitConsumerOffsetDelete(context.Context, operations.RequestIdentity, kafka.DeleteConsumerGroupOffsetRequest) (storage.OperationRecord, bool, error)
	SubmitConsumerGroupDelete(context.Context, operations.RequestIdentity, kafka.DeleteConsumerGroupRequest) (storage.OperationRecord, bool, error)
	SubmitConsumerRemoveMembers(context.Context, operations.RequestIdentity, kafka.RemoveConsumerGroupMembersRequest) (storage.OperationRecord, bool, error)
}
type KafkaConsumerGroupOperator interface {
	ResetConsumerGroupOffsets(context.Context, kafka.ClusterConfig, kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error)
}
type ConsumerOffsetResetPreviewCodec interface {
	Issue(context.Context, operations.RequestIdentity, kafka.ResetConsumerGroupOffsetsRequest, kafka.ResetConsumerGroupOffsetsResult) (string, time.Time, error)
	Verify(context.Context, operations.RequestIdentity, string) (kafka.ResetConsumerGroupOffsetsRequest, kafka.ResetConsumerGroupOffsetsResult, error)
}

type KafkaClusterFeatureOperator interface {
	PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error)
}
type ClusterFeaturePreviewCodec interface {
	Issue(context.Context, operations.RequestIdentity, kafka.ClusterFeatureUpdatePlan) (string, time.Time, error)
	Verify(context.Context, operations.RequestIdentity, string) (kafka.ClusterFeatureUpdatePlan, error)
}

type DurableOperationStore interface {
	ListOperations(context.Context, string, string, string, int) ([]storage.OperationRecord, error)
	ListOperationsPage(context.Context, storage.OperationListRequest) (storage.OperationPage, error)
}

type KafkaMutationAuthorizer interface {
	AuthorizeKafkaMutation(context.Context, storage.Cluster, string, string) (operations.RequestIdentity, error)
}

type SecretManagementAuthorizer interface {
	AuthorizeSecretManagement(context.Context) (storage.AuditEvent, error)
}

type KerberosMaterialStore interface {
	ListKerberosMaterials(context.Context) ([]storage.KerberosMaterial, error)
	GetKerberosMaterial(context.Context, string) (storage.KerberosMaterial, error)
}

type KerberosMaterialMutator interface {
	Add(context.Context, string, string, []byte, storage.AuditEvent) error
	Replace(context.Context, string, []byte, storage.AuditEvent) error
	Delete(context.Context, string, storage.AuditEvent) error
}

type KerberosAuditRecorder interface {
	RecordAuditEvent(context.Context, storage.AuditEvent) (storage.AuditEvent, error)
}

type ReassignmentPreviewCodec interface {
	Issue(context.Context, operations.RequestIdentity, kafka.PartitionReassignmentPlan) (string, time.Time, error)
	Verify(context.Context, operations.RequestIdentity, string) (kafka.PartitionReassignmentPlan, error)
}

type ACLDeletePreviewCodec interface {
	Issue(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest, kafka.DeleteACLResult) (string, time.Time, error)
	Verify(context.Context, kafka.ClusterConfig, string, string) (kafka.DeleteACLRequest, []kafka.ACLBinding, error)
}

type DeleteRecordsPreviewCodec interface {
	Issue(context.Context, kafka.ClusterConfig, kafka.DeleteRecordsResult) (string, time.Time, error)
	Verify(context.Context, kafka.ClusterConfig, string, string) (kafka.DeleteRecordsRequest, error)
}

type ClusterStore interface {
	ListClusters(context.Context) ([]storage.Cluster, error)
	GetCluster(context.Context, string) (storage.Cluster, error)
}

type SessionClusterMutationStore interface {
	SelectSessionClusterWithAudit(context.Context, string, string, storage.AuditEvent) error
}

// ClusterSelectionAuthorizer derives the non-bearer session ID and audit event
// from trusted transport context, never from client request fields.
type ClusterSelectionAuthorizer interface {
	AuthorizeClusterSelection(context.Context, storage.Cluster) (string, storage.AuditEvent, error)
}

type AuditStore interface {
	ListAuditEvents(context.Context, int) ([]storage.AuditEvent, error)
}

type AccessStore interface {
	ListAccessRoles(context.Context) ([]storage.AccessRole, error)
	ListAccessGroups(context.Context) ([]storage.AccessGroup, error)
	GetAccessGroup(context.Context, string) (storage.AccessGroup, error)
	GetAccessRole(context.Context, string) (storage.AccessRole, error)
	GetIdentityPrincipal(context.Context, string, string) (storage.IdentityPrincipal, error)
	ListIdentityPrincipals(context.Context) ([]storage.IdentityPrincipal, error)
	ListUserGroupAssignments(context.Context) ([]storage.UserGroupAssignment, error)
	ListUserGroupAssignmentsForPrincipal(context.Context, string, string) ([]storage.UserGroupAssignment, error)
}

type AccessMutationStore interface {
	UpsertAccessRoleWithAudit(context.Context, storage.AccessRole, storage.AuditEvent) error
	DeleteAccessRoleWithAudit(context.Context, string, storage.AuditEvent) error
	UpsertAccessGroupWithAudit(context.Context, storage.AccessGroup, storage.AuditEvent) error
	DeleteAccessGroupWithAudit(context.Context, string, storage.AuditEvent) error
	ReplaceUserGroupAssignmentsWithAudit(context.Context, string, string, []string, storage.AuditEvent) error
}

type AccessManagementAuthorizer interface {
	AuthorizeAccessManagement(context.Context) (storage.AuditEvent, error)
}
