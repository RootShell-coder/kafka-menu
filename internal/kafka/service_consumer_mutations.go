package kafka

import (
	"context"
	"fmt"
	"strings"
)

func (s Service) DeleteConsumerGroup(ctx context.Context, cfg ClusterConfig, request DeleteConsumerGroupRequest) (OperationResult, error) {
	const operation = "consumer_group.delete"
	request.GroupID = strings.TrimSpace(request.GroupID)
	target := OperationTarget{Type: "consumer_group", Name: request.GroupID}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if request.GroupID == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("consumer group id is required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureConsumerGroupDelete, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error {
		if err := ensureConsumerGroupOffsetsCanReset(admin, request.GroupID); err != nil {
			return err
		}
		return admin.DeleteConsumerGroup(request)
	}); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func (s Service) RemoveConsumerGroupMembers(ctx context.Context, cfg ClusterConfig, request RemoveConsumerGroupMembersRequest) (OperationResult, error) {
	const operation = "consumer_group.remove_member"
	request.GroupID = strings.TrimSpace(request.GroupID)
	seen := make(map[string]struct{}, len(request.GroupInstanceIDs))
	targets := make([]OperationTarget, 0, len(request.GroupInstanceIDs))
	for idx, id := range request.GroupInstanceIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("group instance id is required"), false, false)
		}
		if _, ok := seen[id]; ok {
			return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("group instance id %q is listed more than once", id), false, false)
		}
		seen[id] = struct{}{}
		request.GroupInstanceIDs[idx] = id
		targets = append(targets, OperationTarget{Type: "consumer_group_member", Name: request.GroupID + ":" + id})
	}
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if request.GroupID == "" || len(targets) == 0 {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("consumer group and at least one group instance id are required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureConsumerGroupRemove, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.RemoveConsumerGroupMembers(request) }); err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSucceeded), nil
}
