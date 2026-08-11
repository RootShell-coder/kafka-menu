package kafka

import (
	"context"
	"fmt"
	"strings"
)

func (s Service) ElectPreferredLeaders(ctx context.Context, cfg ClusterConfig, request ElectPreferredLeadersRequest) (OperationResult, error) {
	const operation = "broker.elect_preferred_leader"
	request.Topic = strings.TrimSpace(request.Topic)
	targets := make([]OperationTarget, 0, len(request.Partitions))
	seen := make(map[int32]struct{}, len(request.Partitions))
	for _, partition := range request.Partitions {
		if partition < 0 {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("partition must be zero or greater"), false, false)
		}
		if _, ok := seen[partition]; ok {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("partition %d is listed more than once", partition), false, false)
		}
		seen[partition] = struct{}{}
		targets = append(targets, OperationTarget{Type: "topic_partition_leader", Topic: request.Topic, Partition: partition, HasPartition: true})
	}
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if request.Topic == "" || len(targets) == 0 {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("topic and at least one partition are required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureBrokerElectLeader, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.ElectPreferredLeaders(request) }); err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSubmitted), nil
}

func (s Service) ElectUncleanLeaders(ctx context.Context, cfg ClusterConfig, request ElectUncleanLeadersRequest) (OperationResult, error) {
	const operation = "broker.elect_unclean_leader"
	request.Topic = strings.TrimSpace(request.Topic)
	targets := make([]OperationTarget, 0, len(request.Partitions))
	seen := make(map[int32]struct{}, len(request.Partitions))
	for _, partition := range request.Partitions {
		if partition < 0 {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("partition must be zero or greater"), false, false)
		}
		if _, ok := seen[partition]; ok {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("partition %d is listed more than once", partition), false, false)
		}
		seen[partition] = struct{}{}
		targets = append(targets, OperationTarget{Type: "topic_partition_leader", Topic: request.Topic, Partition: partition, HasPartition: true})
	}
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if request.Topic == "" || len(targets) == 0 {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("topic and at least one partition are required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureBrokerElectUncleanLeader, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}
	err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error {
		details, err := admin.DescribeTopics([]string{request.Topic})
		if err != nil {
			return fmt.Errorf("verify offline partitions: %w", err)
		}
		if len(details) != 1 {
			return fmt.Errorf("topic %q was not returned by Kafka", request.Topic)
		}
		partitions := make(map[int32]PartitionDetail, len(details[0].Partitions))
		for _, partition := range details[0].Partitions {
			partitions[partition.ID] = partition
		}
		for _, partitionID := range request.Partitions {
			partition, ok := partitions[partitionID]
			if !ok {
				return fmt.Errorf("partition %s[%d] does not exist", request.Topic, partitionID)
			}
			if partition.Leader >= 0 {
				return fmt.Errorf("partition %s[%d] already has leader %d; unclean election is allowed only for leaderless partitions", request.Topic, partitionID, partition.Leader)
			}
		}
		return admin.ElectUncleanLeaders(request)
	})
	if err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSubmitted), nil
}
