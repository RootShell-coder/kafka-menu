package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/IBM/sarama"
)

func (s Service) ListConsumerGroupOffsetsBatch(ctx context.Context, cfg ClusterConfig, groups []string) (map[string][]GroupOffsetSummary, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if len(groups) == 0 || len(groups) > 100 {
		return nil, fmt.Errorf("consumer group batch must contain between 1 and 100 groups")
	}
	normalized := make([]string, 0, len(groups))
	seen := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		group = strings.TrimSpace(group)
		if group == "" {
			return nil, fmt.Errorf("consumer group id is required")
		}
		if _, exists := seen[group]; exists {
			return nil, fmt.Errorf("duplicate consumer group %q", group)
		}
		seen[group] = struct{}{}
		normalized = append(normalized, group)
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (map[string][]GroupOffsetSummary, error) {
		batch, batchErr := admin.ListConsumerGroupOffsetsBatch(normalized)
		if batchErr == nil {
			return batch, nil
		}
		if !errors.Is(batchErr, sarama.ErrUnsupportedVersion) {
			return nil, batchErr
		}
		fallback := make(map[string][]GroupOffsetSummary, len(normalized))
		for _, group := range normalized {
			offsets, singleErr := admin.ListConsumerGroupOffsets(group)
			if singleErr != nil {
				return nil, singleErr
			}
			fallback[group] = offsets
		}
		return fallback, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list Kafka consumer group offsets batch: %w", err)
	}
	return result, nil
}

// SummarizeConsumerGroupOffsets preserves missing and per-partition error
// states instead of presenting an incomplete lag total as authoritative.
func SummarizeConsumerGroupOffsets(groups []string, offsets map[string][]GroupOffsetSummary) map[string]ConsumerGroupLagSummary {
	summaries := make(map[string]ConsumerGroupLagSummary, len(groups))
	for _, group := range groups {
		rows, exists := offsets[group]
		summary := ConsumerGroupLagSummary{GroupID: group, Available: exists, OffsetCount: len(rows)}
		for _, row := range rows {
			if row.ErrorMessage != "" || row.Lag < 0 {
				summary.Available = false
				summary.ErrorCount++
				continue
			}
			summary.TotalLag += row.Lag
		}
		summaries[group] = summary
	}
	return summaries
}

func (s Service) ListConsumerGroupOffsets(ctx context.Context, cfg ClusterConfig, group string) ([]GroupOffsetSummary, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if group == "" {
		return nil, nil
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]GroupOffsetSummary, error) {
		return admin.ListConsumerGroupOffsets(group)
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka consumer group offsets: %w", err)
	}
	return result, nil
}

func (s Service) DeleteConsumerGroupOffset(ctx context.Context, cfg ClusterConfig, request DeleteConsumerGroupOffsetRequest) (OperationResult, error) {
	const operation = "consumer_group.offset_delete"
	target := OperationTarget{Type: "consumer_group_offset", Name: strings.TrimSpace(request.GroupID), Topic: strings.TrimSpace(request.Topic), Partition: request.Partition, HasPartition: request.Partition >= 0}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.GroupID) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("consumer group id is required"), false, false)
	}
	if strings.TrimSpace(request.Topic) == "" {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("topic is required"), false, false)
	}
	if request.Partition < 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("partition must be greater than or equal to zero"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureConsumerOffsetDelete, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.DeleteConsumerGroupOffset(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func (s Service) ListConsumerGroups(ctx context.Context, cfg ClusterConfig) ([]ConsumerGroupSummary, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]ConsumerGroupSummary, error) {
		return admin.ListConsumerGroups()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka consumer groups: %w", err)
	}
	return result, nil
}

func (s Service) DescribeConsumerGroup(ctx context.Context, cfg ClusterConfig, group string) (ConsumerGroupDetail, error) {
	if err := cfg.Validate(); err != nil {
		return ConsumerGroupDetail{}, err
	}
	group = strings.TrimSpace(group)
	if group == "" {
		return ConsumerGroupDetail{}, fmt.Errorf("consumer group id is required")
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (ConsumerGroupDetail, error) {
		return admin.DescribeConsumerGroup(group)
	})
	if err != nil {
		return ConsumerGroupDetail{}, fmt.Errorf("describe kafka consumer group: %w", err)
	}
	return result, nil
}
