package kafka

import (
	"context"
	"fmt"
	"strings"
)

func (s Service) DescribeTopics(ctx context.Context, cfg ClusterConfig, topics []string) ([]TopicDetail, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if len(topics) == 0 {
		return nil, nil
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]TopicDetail, error) {
		return admin.DescribeTopics(topics)
	})
	if err != nil {
		return nil, fmt.Errorf("describe kafka topics: %w", err)
	}
	return result, nil
}

func (s Service) ListTopics(ctx context.Context, cfg ClusterConfig) ([]TopicSummary, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]TopicSummary, error) {
		return admin.ListTopics()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka topics: %w", err)
	}
	return result, nil
}

func (s Service) CreateTopic(ctx context.Context, cfg ClusterConfig, request CreateTopicRequest) (OperationResult, error) {
	const operation = "topic.create"
	target := OperationTarget{Type: "topic", Name: strings.TrimSpace(request.Name)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.Name) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic name is required"), false, false)
	}
	if request.Partitions <= 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("partitions must be greater than zero"), false, false)
	}
	if request.ReplicationFactor <= 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("replication factor must be greater than zero"), false, false)
	}
	for key := range request.Configs {
		if strings.TrimSpace(key) == "" {
			return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic config key is required"), false, false)
		}
	}
	if err := s.requireFeature(ctx, cfg, FeatureTopicCreate, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.CreateTopic(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, request.ValidateOnly), nil
}

func (s Service) CreatePartitions(ctx context.Context, cfg ClusterConfig, request CreatePartitionsRequest) (OperationResult, error) {
	const operation = "topic.create_partitions"
	target := OperationTarget{Type: "topic", Name: strings.TrimSpace(request.Name)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.Name) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic name is required"), false, false)
	}
	if request.TotalPartitions <= 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("total partitions must be greater than zero"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureTopicCreatePartitions, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.CreatePartitions(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, request.ValidateOnly), nil
}

func (s Service) DeleteTopic(ctx context.Context, cfg ClusterConfig, request DeleteTopicRequest) (OperationResult, error) {
	const operation = "topic.delete"
	target := OperationTarget{Type: "topic", Name: strings.TrimSpace(request.Name)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.Name) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic name is required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureTopicDelete, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.DeleteTopic(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func (s Service) AlterTopicConfigs(ctx context.Context, cfg ClusterConfig, request AlterTopicConfigsRequest) (OperationResult, error) {
	const operation = "topic.alter_config"
	target := OperationTarget{Type: "topic", Name: strings.TrimSpace(request.Name)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.Name) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic name is required"), false, false)
	}
	if len(request.Configs) == 0 && len(request.DeleteKeys) == 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("at least one topic config change is required"), false, false)
	}
	seen := make(map[string]bool, len(request.Configs)+len(request.DeleteKeys))
	for key, value := range request.Configs {
		key = strings.TrimSpace(key)
		if key == "" {
			return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic config key is required"), false, false)
		}
		if strings.TrimSpace(value) == "" {
			return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic config %s value is required", key), false, false)
		}
		seen[key] = true
	}
	for _, key := range request.DeleteKeys {
		key = strings.TrimSpace(key)
		if key == "" {
			return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic config reset key is required"), false, false)
		}
		if seen[key] {
			return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic config %s cannot be set and reset in the same request", key), false, false)
		}
		seen[key] = true
	}
	if err := s.requireFeature(ctx, cfg, FeatureTopicAlterConfig, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.AlterTopicConfigs(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, request.ValidateOnly), nil
}
