package operations

import (
	"context"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeClusterStore struct {
	cluster storage.Cluster
	err     error
}

func (s fakeClusterStore) GetCluster(context.Context, string) (storage.Cluster, error) {
	return s.cluster, s.err
}

type fakeReassignmentOperator struct {
	alterCalls             int
	cancelCalls            int
	alterErr               error
	active                 []kafka.PartitionReassignment
	topics                 []kafka.TopicDetail
	plan                   kafka.PartitionReassignmentPlan
	electCalls             int
	uncleanWaitForDeadline bool
	featurePlan            kafka.ClusterFeatureUpdatePlan
	featurePlanCalls       int
	featureLevels          kafka.ClusterFeatureLevels
	featureResult          *kafka.OperationResult
	featureErr             error
	consumerOffsets        []kafka.GroupOffsetSummary
	consumerGroups         []kafka.ConsumerGroupSummary
	consumerDetail         kafka.ConsumerGroupDetail
	brokerConfigCalls      int
	brokerConfigResult     *kafka.OperationResult
	brokerConfigErr        error
	topicMutationCalls     int
	quotaMutationCalls     int
	quotas                 []kafka.ClientQuota
	aclMutationCalls       int
	acls                   []kafka.ACLBinding
	scramMutationCalls     int
	scram                  []kafka.SCRAMCredential
	deleteRecordsCalls     int
	deleteRecordsPreview   kafka.DeleteRecordsResult
	produceCalls           int
	produceBatchCalls      int
}

func (f *fakeReassignmentOperator) PlanPartitionReassignment(_ context.Context, _ kafka.ClusterConfig, request kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error) {
	if f.plan.Topic != "" {
		return f.plan, nil
	}
	changes := make([]kafka.PartitionReassignmentPlanChange, 0, len(request.Changes))
	for _, change := range request.Changes {
		changes = append(changes, kafka.PartitionReassignmentPlanChange{Partition: change.Partition, CurrentReplicas: []int32{1, 2}, TargetReplicas: change.TargetReplicas})
	}
	return kafka.PartitionReassignmentPlan{Topic: request.Topic, Changes: changes}, nil
}

func (f *fakeReassignmentOperator) AlterPartitionReassignments(context.Context, kafka.ClusterConfig, kafka.AlterPartitionReassignmentsRequest) (kafka.OperationResult, error) {
	f.alterCalls++
	result := kafka.NewOperationResult("partition_reassignment.alter", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusSubmitted}})
	return result, f.alterErr
}
func (f *fakeReassignmentOperator) CancelPartitionReassignments(context.Context, kafka.ClusterConfig, kafka.CancelPartitionReassignmentsRequest) (kafka.OperationResult, error) {
	f.cancelCalls++
	return kafka.NewOperationResult("partition_reassignment.cancel", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusSubmitted}}), nil
}
func (f *fakeReassignmentOperator) ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error) {
	return f.active, nil
}
func (f *fakeReassignmentOperator) DescribeTopics(context.Context, kafka.ClusterConfig, []string) ([]kafka.TopicDetail, error) {
	return f.topics, nil
}
func (f *fakeReassignmentOperator) ElectPreferredLeaders(context.Context, kafka.ClusterConfig, kafka.ElectPreferredLeadersRequest) (kafka.OperationResult, error) {
	f.electCalls++
	return kafka.NewOperationResult(OperationPreferredLeader, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusSubmitted}}), nil
}

func (f *fakeReassignmentOperator) ElectUncleanLeaders(ctx context.Context, _ kafka.ClusterConfig, _ kafka.ElectUncleanLeadersRequest) (kafka.OperationResult, error) {
	if f.uncleanWaitForDeadline {
		<-ctx.Done()
		target := kafka.OperationTarget{Type: "topic_partition", Topic: "orders", Partition: 0, HasPartition: true}
		err := &kafka.OperationError{Code: kafka.ErrorCodeTimeout, Operation: OperationUncleanLeader, Target: target, Retriable: true, OutcomeUnknown: true, Err: ctx.Err()}
		return kafka.NewOperationResult(OperationUncleanLeader, []kafka.TargetResult{{Target: target, Status: kafka.OperationStatusOutcomeUnknown, Error: err}}), err
	}
	return kafka.NewOperationResult(OperationUncleanLeader, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusSubmitted}}), nil
}
func (f *fakeReassignmentOperator) PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error) {
	f.featurePlanCalls++
	return f.featurePlan, nil
}
func (f *fakeReassignmentOperator) UpdateClusterFeatures(context.Context, kafka.ClusterConfig, kafka.UpdateClusterFeaturesRequest) (kafka.OperationResult, error) {
	if f.featureResult != nil {
		return *f.featureResult, f.featureErr
	}
	return kafka.NewOperationResult(OperationClusterFeatures, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "cluster_feature", Name: "metadata.version"}, Status: kafka.OperationStatusSubmitted}}), nil
}
func (f *fakeReassignmentOperator) ListClusterFeatureLevels(context.Context, kafka.ClusterConfig) (kafka.ClusterFeatureLevels, error) {
	return f.featureLevels, nil
}
func (f *fakeReassignmentOperator) ResetConsumerGroupOffsets(_ context.Context, _ kafka.ClusterConfig, request kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error) {
	offsets := []kafka.ConsumerGroupOffsetReset{{GroupID: request.GroupID, Topic: request.Topic, Partition: 0, Current: 1, LogEnd: 10, NewOffset: 5}}
	status := kafka.OperationStatusSucceeded
	if request.PreviewOnly {
		status = kafka.OperationStatusPreviewed
	}
	return kafka.ResetConsumerGroupOffsetsResult{Operation: kafka.NewOperationResult(OperationConsumerOffsetReset, []kafka.TargetResult{{Status: status}}), GroupID: request.GroupID, PreviewOnly: request.PreviewOnly, Offsets: offsets}, nil
}
func (f *fakeReassignmentOperator) DeleteConsumerGroupOffset(context.Context, kafka.ClusterConfig, kafka.DeleteConsumerGroupOffsetRequest) (kafka.OperationResult, error) {
	return kafka.NewOperationResult(OperationConsumerOffsetDelete, []kafka.TargetResult{{Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) DeleteConsumerGroup(context.Context, kafka.ClusterConfig, kafka.DeleteConsumerGroupRequest) (kafka.OperationResult, error) {
	return kafka.NewOperationResult(OperationConsumerGroupDelete, []kafka.TargetResult{{Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) RemoveConsumerGroupMembers(context.Context, kafka.ClusterConfig, kafka.RemoveConsumerGroupMembersRequest) (kafka.OperationResult, error) {
	return kafka.NewOperationResult(OperationConsumerRemoveMembers, []kafka.TargetResult{{Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) ListConsumerGroupOffsets(context.Context, kafka.ClusterConfig, string) ([]kafka.GroupOffsetSummary, error) {
	return f.consumerOffsets, nil
}
func (f *fakeReassignmentOperator) ListConsumerGroups(context.Context, kafka.ClusterConfig) ([]kafka.ConsumerGroupSummary, error) {
	return f.consumerGroups, nil
}
func (f *fakeReassignmentOperator) DescribeConsumerGroup(context.Context, kafka.ClusterConfig, string) (kafka.ConsumerGroupDetail, error) {
	return f.consumerDetail, nil
}
func (f *fakeReassignmentOperator) AlterBrokerConfigs(context.Context, kafka.ClusterConfig, kafka.AlterBrokerConfigsRequest) (kafka.OperationResult, error) {
	f.brokerConfigCalls++
	if f.brokerConfigResult != nil {
		return *f.brokerConfigResult, f.brokerConfigErr
	}
	return kafka.NewOperationResult(OperationBrokerConfig, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) CreateTopic(_ context.Context, _ kafka.ClusterConfig, request kafka.CreateTopicRequest) (kafka.OperationResult, error) {
	f.topicMutationCalls++
	return kafka.NewOperationResult(OperationTopicCreate, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Name}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) DeleteTopic(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteTopicRequest) (kafka.OperationResult, error) {
	f.topicMutationCalls++
	return kafka.NewOperationResult(OperationTopicDelete, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Name}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) CreatePartitions(_ context.Context, _ kafka.ClusterConfig, request kafka.CreatePartitionsRequest) (kafka.OperationResult, error) {
	f.topicMutationCalls++
	return kafka.NewOperationResult(OperationTopicPartitions, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Name}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) AlterTopicConfigs(_ context.Context, _ kafka.ClusterConfig, request kafka.AlterTopicConfigsRequest) (kafka.OperationResult, error) {
	f.topicMutationCalls++
	return kafka.NewOperationResult(OperationTopicConfig, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Name}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) AlterClientQuota(_ context.Context, _ kafka.ClusterConfig, request kafka.AlterClientQuotaRequest) (kafka.OperationResult, error) {
	f.quotaMutationCalls++
	return kafka.NewOperationResult(OperationQuotaAlter, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "client_quota", Name: request.ConfigKey}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) ListClientQuotas(context.Context, kafka.ClusterConfig) ([]kafka.ClientQuota, error) {
	return f.quotas, nil
}
func (f *fakeReassignmentOperator) CreateACLBatch(_ context.Context, _ kafka.ClusterConfig, request kafka.CreateACLBatchRequest) (kafka.OperationResult, error) {
	f.aclMutationCalls++
	results := make([]kafka.TargetResult, 0, len(request.Bindings))
	for _, binding := range request.Bindings {
		results = append(results, kafka.TargetResult{Target: kafka.OperationTarget{Type: "acl", Name: binding.ResourceName}, Status: kafka.OperationStatusSucceeded})
	}
	return kafka.NewOperationResult(OperationACLCreate, results), nil
}
func (f *fakeReassignmentOperator) DeleteACL(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteACLRequest) (kafka.DeleteACLResult, error) {
	f.aclMutationCalls++
	return kafka.DeleteACLResult{Operation: kafka.NewOperationResult(OperationACLDelete, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "acl", Name: request.Binding.ResourceName}, Status: kafka.OperationStatusSucceeded}}), Deleted: 1, Matches: []kafka.ACLBinding{request.Binding}}, nil
}
func (f *fakeReassignmentOperator) ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error) {
	return f.acls, nil
}
func (f *fakeReassignmentOperator) UpsertSCRAMCredential(_ context.Context, _ kafka.ClusterConfig, request kafka.UpsertSCRAMCredentialRequest) (kafka.OperationResult, error) {
	f.scramMutationCalls++
	return kafka.NewOperationResult(OperationSCRAMUpsert, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "scram_credential", Name: request.User + ":" + request.Mechanism}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) DeleteSCRAMCredential(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteSCRAMCredentialRequest) (kafka.OperationResult, error) {
	f.scramMutationCalls++
	return kafka.NewOperationResult(OperationSCRAMDelete, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "scram_credential", Name: request.User + ":" + request.Mechanism}, Status: kafka.OperationStatusSucceeded}}), nil
}
func (f *fakeReassignmentOperator) ListSCRAMCredentials(context.Context, kafka.ClusterConfig) ([]kafka.SCRAMCredential, error) {
	return f.scram, nil
}
func (f *fakeReassignmentOperator) DeleteRecords(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteRecordsRequest) (kafka.DeleteRecordsResult, error) {
	f.deleteRecordsCalls++
	if request.PreviewOnly {
		return f.deleteRecordsPreview, nil
	}
	return kafka.DeleteRecordsResult{Operation: kafka.NewOperationResult(OperationDeleteRecords, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition_records", Topic: request.Topic, Partition: request.Partitions[0].Partition, HasPartition: true}, Status: kafka.OperationStatusSubmitted}}), Topic: request.Topic, Partitions: []kafka.DeleteRecordsPartitionResult{{Partition: request.Partitions[0].Partition, BeforeOffset: request.Partitions[0].BeforeOffset}}}, nil
}
func (f *fakeReassignmentOperator) ProduceMessage(_ context.Context, _ kafka.ClusterConfig, request kafka.ProduceMessageRequest) (kafka.ProduceMessageResult, error) {
	f.produceCalls++
	return kafka.ProduceMessageResult{Operation: kafka.NewOperationResult(OperationMessageProduce, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: request.Topic}, Status: kafka.OperationStatusSucceeded}}), Partition: 2, Offset: 42}, nil
}
func (f *fakeReassignmentOperator) ProduceMessageBatch(_ context.Context, _ kafka.ClusterConfig, request kafka.ProduceMessageBatchRequest) (kafka.ProduceMessageBatchResult, error) {
	f.produceBatchCalls++
	return kafka.ProduceMessageBatchResult{Operation: kafka.NewOperationResult(OperationMessageProduceBatch, []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "message", Name: request.Messages[0].Topic}, Status: kafka.OperationStatusSucceeded}}), Messages: []kafka.ProduceMessageResult{{Partition: 1, Offset: 9}}}, nil
}
