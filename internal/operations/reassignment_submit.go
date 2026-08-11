package operations

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func (m *ReassignmentManager) SubmitAlter(ctx context.Context, identity RequestIdentity, plan kafka.PartitionReassignmentPlan) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "alter", Topic: plan.Topic, Changes: append([]kafka.PartitionReassignmentPlanChange(nil), plan.Changes...)}
	return m.submit(ctx, identity, OperationReassignmentAlter, target, func(callCtx context.Context, cfg kafka.ClusterConfig) error {
		changes := make([]kafka.PartitionReassignmentChange, 0, len(plan.Changes))
		for _, change := range plan.Changes {
			changes = append(changes, kafka.PartitionReassignmentChange{Partition: change.Partition, TargetReplicas: append([]int32(nil), change.TargetReplicas...)})
		}
		current, err := m.kafka.PlanPartitionReassignment(callCtx, cfg, kafka.PartitionReassignmentRequest{Topic: plan.Topic, Changes: changes})
		if err != nil {
			return err
		}
		if !equalReassignmentPlans(plan, current) {
			return fmt.Errorf("reassignment preview is stale; preview again before applying")
		}
		return nil
	}, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.AlterPartitionReassignments(callCtx, cfg, kafka.AlterPartitionReassignmentsRequest{Plan: plan})
	})
}

func (m *ReassignmentManager) SubmitCancel(ctx context.Context, identity RequestIdentity, request kafka.CancelPartitionReassignmentsRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "cancel", Topic: request.Topic, Partitions: append([]int32(nil), request.Partitions...)}
	return m.submit(ctx, identity, OperationReassignmentCancel, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.CancelPartitionReassignments(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitPreferredLeaders(ctx context.Context, identity RequestIdentity, request kafka.ElectPreferredLeadersRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "preferred_leader", Topic: request.Topic, Partitions: append([]int32(nil), request.Partitions...)}
	return m.submit(ctx, identity, OperationPreferredLeader, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.ElectPreferredLeaders(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitUncleanLeaders(ctx context.Context, identity RequestIdentity, request kafka.ElectUncleanLeadersRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "unclean_leader", Topic: request.Topic, Partitions: append([]int32(nil), request.Partitions...)}
	return m.submit(ctx, identity, OperationUncleanLeader, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.ElectUncleanLeaders(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitClusterFeatureUpdates(ctx context.Context, identity RequestIdentity, plan kafka.ClusterFeatureUpdatePlan) (storage.OperationRecord, bool, error) {
	planCopy := plan
	target := reassignmentTarget{Kind: "cluster_features", FeaturePlan: &planCopy}
	// UpdateClusterFeatures re-reads and compares the finalized feature epoch
	// immediately before UpdateFeatures. A second manager-level preflight used
	// to perform the same read first, creating an unnecessary epoch race on an
	// active KRaft cluster and hiding the plain preflight error behind the
	// generic kafka_operation_failed durable error.
	return m.submit(ctx, identity, OperationClusterFeatures, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.UpdateClusterFeatures(callCtx, cfg, kafka.UpdateClusterFeaturesRequest{Plan: plan})
	})
}

func (m *ReassignmentManager) SubmitConsumerOffsetReset(ctx context.Context, identity RequestIdentity, request kafka.ResetConsumerGroupOffsetsRequest, preview kafka.ResetConsumerGroupOffsetsResult) (storage.OperationRecord, bool, error) {
	apply := request
	apply.PreviewOnly = false
	target := reassignmentTarget{Kind: "consumer_offset_reset", ConsumerGroup: request.GroupID, ConsumerTopic: request.Topic, ResetRequest: &apply, ResetOffsets: append([]kafka.ConsumerGroupOffsetReset(nil), preview.Offsets...)}
	return m.submit(ctx, identity, OperationConsumerOffsetReset, target, func(callCtx context.Context, cfg kafka.ClusterConfig) error {
		check := request
		check.PreviewOnly = true
		current, err := m.kafka.ResetConsumerGroupOffsets(callCtx, cfg, check)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(preview.Offsets, current.Offsets) {
			return fmt.Errorf("consumer offset preview is stale; preview again before applying")
		}
		return nil
	}, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		result, err := m.kafka.ResetConsumerGroupOffsets(callCtx, cfg, apply)
		return result.Operation, err
	})
}

func (m *ReassignmentManager) SubmitConsumerOffsetDelete(ctx context.Context, identity RequestIdentity, request kafka.DeleteConsumerGroupOffsetRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "consumer_offset_delete", ConsumerGroup: request.GroupID, ConsumerTopic: request.Topic, Partitions: []int32{request.Partition}}
	return m.submit(ctx, identity, OperationConsumerOffsetDelete, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.DeleteConsumerGroupOffset(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitConsumerGroupDelete(ctx context.Context, identity RequestIdentity, request kafka.DeleteConsumerGroupRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "consumer_group_delete", ConsumerGroup: request.GroupID}
	return m.submit(ctx, identity, OperationConsumerGroupDelete, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.DeleteConsumerGroup(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitConsumerRemoveMembers(ctx context.Context, identity RequestIdentity, request kafka.RemoveConsumerGroupMembersRequest) (storage.OperationRecord, bool, error) {
	target := reassignmentTarget{Kind: "consumer_remove_members", ConsumerGroup: request.GroupID, GroupInstances: append([]string(nil), request.GroupInstanceIDs...)}
	return m.submit(ctx, identity, OperationConsumerRemoveMembers, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.RemoveConsumerGroupMembers(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitBrokerConfigs(ctx context.Context, identity RequestIdentity, request kafka.AlterBrokerConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	setKeys := make([]string, 0, len(request.Set))
	for key := range request.Set {
		setKeys = append(setKeys, key)
	}
	sort.Strings(setKeys)
	deleteKeys := append([]string(nil), request.Delete...)
	sort.Strings(deleteKeys)
	target := brokerConfigTarget{Kind: "broker_config", BrokerIDs: append([]int32(nil), request.BrokerIDs...), SetKeys: setKeys, DeleteKeys: deleteKeys}
	return m.submitImmediate(ctx, identity, OperationBrokerConfig, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.AlterBrokerConfigs(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitCreateTopic(ctx context.Context, identity RequestIdentity, request kafka.CreateTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	target := topicMutationTarget{Kind: "topic_create", Topic: request.Name, Partitions: request.Partitions, ReplicationFactor: request.ReplicationFactor, SetKeys: sortedMapKeys(request.Configs)}
	return m.submitImmediate(ctx, identity, OperationTopicCreate, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.ValidateOnly = false
		return m.kafka.CreateTopic(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitDeleteTopic(ctx context.Context, identity RequestIdentity, request kafka.DeleteTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	target := topicMutationTarget{Kind: "topic_delete", Topic: request.Name}
	return m.submitImmediate(ctx, identity, OperationTopicDelete, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.DeleteTopic(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitCreatePartitions(ctx context.Context, identity RequestIdentity, request kafka.CreatePartitionsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	target := topicMutationTarget{Kind: "topic_partitions", Topic: request.Name, Partitions: request.TotalPartitions}
	return m.submitImmediate(ctx, identity, OperationTopicPartitions, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.ValidateOnly = false
		return m.kafka.CreatePartitions(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitAlterTopicConfigs(ctx context.Context, identity RequestIdentity, request kafka.AlterTopicConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	deleteKeys := append([]string(nil), request.DeleteKeys...)
	sort.Strings(deleteKeys)
	target := topicMutationTarget{Kind: "topic_config", Topic: request.Name, SetKeys: sortedMapKeys(request.Configs), DeleteKeys: deleteKeys}
	return m.submitImmediate(ctx, identity, OperationTopicConfig, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.ValidateOnly = false
		return m.kafka.AlterTopicConfigs(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitAlterClientQuota(ctx context.Context, identity RequestIdentity, request kafka.AlterClientQuotaRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	entity := make([]quotaEntityTarget, 0, len(request.Entity))
	for _, item := range request.Entity {
		entity = append(entity, quotaEntityTarget{Type: item.Type, Match: item.Match, Name: item.Name})
	}
	sort.Slice(entity, func(i, j int) bool {
		if entity[i].Type != entity[j].Type {
			return entity[i].Type < entity[j].Type
		}
		if entity[i].Match != entity[j].Match {
			return entity[i].Match < entity[j].Match
		}
		return entity[i].Name < entity[j].Name
	})
	target := quotaMutationTarget{Kind: "quota_alter", Entity: entity, ConfigKey: request.ConfigKey, Value: request.Value, Remove: request.Remove}
	return m.submitImmediate(ctx, identity, OperationQuotaAlter, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.ValidateOnly = false
		return m.kafka.AlterClientQuota(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitCreateACLs(ctx context.Context, identity RequestIdentity, request kafka.CreateACLBatchRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	bindings := canonicalACLBindings(request.Bindings)
	target := aclMutationTarget{Kind: "acl_create", Bindings: bindings}
	return m.submitImmediate(ctx, identity, OperationACLCreate, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.CreateACLBatch(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitDeleteACLs(ctx context.Context, identity RequestIdentity, request kafka.DeleteACLRequest, matches []kafka.ACLBinding) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	filter := request.Binding
	target := aclMutationTarget{Kind: "acl_delete", Filter: &filter, Bindings: canonicalACLBindings(matches)}
	return m.submitImmediate(ctx, identity, OperationACLDelete, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.ValidateOnly = false
		result, err := m.kafka.DeleteACL(callCtx, cfg, request)
		return result.Operation, err
	})
}

func (m *ReassignmentManager) SubmitUpsertSCRAM(ctx context.Context, identity RequestIdentity, request kafka.UpsertSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	target := scramMutationTarget{Kind: "scram_upsert", User: request.User, Mechanism: request.Mechanism, Iterations: request.Iterations}
	return m.submitImmediate(ctx, identity, OperationSCRAMUpsert, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.UpsertSCRAMCredential(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitDeleteSCRAM(ctx context.Context, identity RequestIdentity, request kafka.DeleteSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	target := scramMutationTarget{Kind: "scram_delete", User: request.User, Mechanism: request.Mechanism}
	return m.submitImmediate(ctx, identity, OperationSCRAMDelete, target, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		return m.kafka.DeleteSCRAMCredential(callCtx, cfg, request)
	})
}

func (m *ReassignmentManager) SubmitDeleteRecords(ctx context.Context, identity RequestIdentity, request kafka.DeleteRecordsRequest) (storage.OperationRecord, kafka.DeleteRecordsResult, bool, error) {
	partitions := append([]kafka.DeleteRecordsPartitionRequest(nil), request.Partitions...)
	sort.Slice(partitions, func(i, j int) bool { return partitions[i].Partition < partitions[j].Partition })
	target := deleteRecordsTarget{Kind: "delete_records", Topic: request.Topic, Partitions: partitions}
	var result kafka.DeleteRecordsResult
	record, created, err := m.submit(ctx, identity, OperationDeleteRecords, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		request.PreviewOnly = false
		var executeErr error
		result, executeErr = m.kafka.DeleteRecords(callCtx, cfg, request)
		return result.Operation, executeErr
	})
	if !created {
		result = kafka.DeleteRecordsResult{Operation: operationResultFromSummary(record.ResultJSON), Topic: request.Topic, Partitions: make([]kafka.DeleteRecordsPartitionResult, 0, len(partitions))}
		for _, partition := range partitions {
			result.Partitions = append(result.Partitions, kafka.DeleteRecordsPartitionResult{Partition: partition.Partition, BeforeOffset: partition.BeforeOffset})
		}
		if err == nil && record.ErrorMessage != "" {
			err = &kafka.OperationError{Code: resultErrorCode(result.Operation), Operation: OperationDeleteRecords, OutcomeUnknown: record.Status == storage.OperationOutcomeUnknown, Err: fmt.Errorf("%s", record.ErrorMessage)}
		}
	}
	return record, result, created, err
}

func (m *ReassignmentManager) SubmitProduceMessage(ctx context.Context, identity RequestIdentity, request kafka.ProduceMessageRequest) (storage.OperationRecord, kafka.ProduceMessageResult, bool, error) {
	target := produceMutationTarget{Kind: "message_produce", Messages: []produceMessageTarget{sanitizedProduceTarget(request)}}
	var result kafka.ProduceMessageResult
	record, created, err := m.submit(ctx, identity, OperationMessageProduce, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		var executeErr error
		result, executeErr = m.kafka.ProduceMessage(callCtx, cfg, request)
		return result.Operation, executeErr
	})
	if !created {
		result.Operation = operationResultFromSummary(record.ResultJSON)
		if err == nil && record.ErrorMessage != "" {
			err = &kafka.OperationError{Code: resultErrorCode(result.Operation), Operation: OperationMessageProduce, OutcomeUnknown: record.Status == storage.OperationOutcomeUnknown, Err: fmt.Errorf("%s", record.ErrorMessage)}
		}
	}
	return record, result, created, err
}

func (m *ReassignmentManager) SubmitProduceMessageBatch(ctx context.Context, identity RequestIdentity, request kafka.ProduceMessageBatchRequest) (storage.OperationRecord, kafka.ProduceMessageBatchResult, bool, error) {
	messages := make([]produceMessageTarget, 0, len(request.Messages))
	for _, message := range request.Messages {
		messages = append(messages, sanitizedProduceTarget(message))
	}
	target := produceMutationTarget{Kind: "message_produce_batch", Messages: messages}
	var result kafka.ProduceMessageBatchResult
	record, created, err := m.submit(ctx, identity, OperationMessageProduceBatch, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		var executeErr error
		result, executeErr = m.kafka.ProduceMessageBatch(callCtx, cfg, request)
		return result.Operation, executeErr
	})
	if !created {
		result.Operation = operationResultFromSummary(record.ResultJSON)
		if err == nil && record.ErrorMessage != "" {
			err = &kafka.OperationError{Code: resultErrorCode(result.Operation), Operation: OperationMessageProduceBatch, OutcomeUnknown: record.Status == storage.OperationOutcomeUnknown, Err: fmt.Errorf("%s", record.ErrorMessage)}
		}
	}
	return record, result, created, err
}

func sanitizedProduceTarget(request kafka.ProduceMessageRequest) produceMessageTarget {
	headerKeys := make([]string, 0, len(request.Headers))
	headerBytes := 0
	for key, value := range request.Headers {
		headerKeys = append(headerKeys, key)
		headerBytes += len(key) + len(value)
	}
	sort.Strings(headerKeys)
	timestamp := ""
	if !request.Timestamp.IsZero() {
		timestamp = request.Timestamp.UTC().Format(time.RFC3339Nano)
	}
	return produceMessageTarget{Topic: request.Topic, Partition: request.Partition, KeyBytes: len(request.Key), ValueBytes: len(request.Value), HeaderBytes: headerBytes, HeaderKeys: headerKeys, Timestamp: timestamp}
}

func (m *ReassignmentManager) submitImmediate(ctx context.Context, identity RequestIdentity, operation string, target any, execute func(context.Context, kafka.ClusterConfig) (kafka.OperationResult, error)) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	var result kafka.OperationResult
	record, created, err := m.submit(ctx, identity, operation, target, nil, func(callCtx context.Context, cfg kafka.ClusterConfig) (kafka.OperationResult, error) {
		var executeErr error
		result, executeErr = execute(callCtx, cfg)
		return result, executeErr
	})
	if !created {
		result = operationResultFromSummary(record.ResultJSON)
		if err == nil && record.ErrorMessage != "" {
			err = &kafka.OperationError{Code: resultErrorCode(result), Operation: operation, OutcomeUnknown: record.Status == storage.OperationOutcomeUnknown, Err: fmt.Errorf("%s", record.ErrorMessage)}
		}
	}
	return record, result, created, err
}

func sortedMapKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (m *ReassignmentManager) submit(_ context.Context, identity RequestIdentity, operation string, target any, preflight func(context.Context, kafka.ClusterConfig) error, execute func(context.Context, kafka.ClusterConfig) (kafka.OperationResult, error)) (storage.OperationRecord, bool, error) {
	targetJSON, _ := json.Marshal(target)
	record := storage.OperationRecord{
		ID: newOperationID(), IdempotencyKey: identity.IdempotencyKey,
		PrincipalSource: identity.PrincipalSource, PrincipalID: identity.PrincipalID, RequestID: identity.RequestID,
		ClusterID: identity.ClusterID, ClusterName: identity.ClusterName, Operation: operation,
		Status: storage.OperationRequested, TargetJSON: string(targetJSON),
	}
	persistenceCtx, cancelPersistence := context.WithTimeout(m.ctx, m.timeout)
	stored, created, err := m.operations.CreateOperation(persistenceCtx, record)
	cancelPersistence()
	if err != nil {
		m.logPersistenceError("create", record, err)
		return stored, created, err
	}
	if !created {
		if stored.TargetJSON != string(targetJSON) {
			return stored, false, &kafka.OperationError{Code: kafka.ErrorCodeConflict, Operation: operation, Err: fmt.Errorf("idempotency key is already bound to a different request")}
		}
		return stored, false, nil
	}
	stored, err = m.updateOperation(stored, storage.OperationRunning, "", "", "mark_running")
	if err != nil {
		return stored, true, err
	}
	configCtx, cancelConfig := context.WithTimeout(m.ctx, m.timeout)
	cfg, err := m.clusterConfig(configCtx, identity.ClusterID)
	cancelConfig()
	if err != nil {
		updated, updateErr := m.updateOperation(stored, storage.OperationFailed, "", sanitizedError(err), "store_config_failure")
		return updated, true, errors.Join(err, updateErr)
	}
	callCtx, cancel := context.WithTimeout(m.ctx, m.timeout)
	if preflight != nil {
		if err := preflight(callCtx, cfg); err != nil {
			cancel()
			updated, updateErr := m.updateOperation(stored, storage.OperationFailed, "", sanitizedError(err), "store_preflight_failure")
			return updated, true, errors.Join(err, updateErr)
		}
	}
	result, operationErr := execute(callCtx, cfg)
	cancel()
	resultJSON, _ := json.Marshal(operationSummary(result))
	if operationErr != nil {
		status := durableStatusFromResult(result.Status)
		if status == storage.OperationSubmitted || status == storage.OperationSucceeded {
			status = storage.OperationFailed
		}
		if details, ok := kafka.ErrorDetails(operationErr); ok && details.OutcomeUnknown {
			status = storage.OperationOutcomeUnknown
		}
		updated, updateErr := m.updateOperation(stored, status, string(resultJSON), sanitizedError(operationErr), "store_operation_failure")
		return updated, true, errors.Join(operationErr, updateErr)
	}
	next := durableStatusFromResult(result.Status)
	stored, err = m.updateOperation(stored, next, string(resultJSON), "", "store_operation_result")
	return stored, true, err
}
