package kafka

import (
	"context"
	"errors"
	"fmt"
	"github.com/IBM/sarama"
	"sort"
	"strings"
	"time"
)

func (s Service) ResetConsumerGroupOffsets(ctx context.Context, cfg ClusterConfig, request ResetConsumerGroupOffsetsRequest) (ResetConsumerGroupOffsetsResult, error) {
	const operation = "consumer_group.offset_reset"
	if err := cfg.Validate(); err != nil {
		return failedOffsetReset(operation, request, ResetConsumerGroupOffsetsResult{}, ErrorCodeInvalidRequest, err, false, false)
	}
	if strings.TrimSpace(request.GroupID) == "" {
		return failedOffsetReset(operation, request, ResetConsumerGroupOffsetsResult{}, ErrorCodeInvalidRequest, fmt.Errorf("consumer group is required"), false, false)
	}
	if strings.TrimSpace(request.Topic) == "" && len(request.Partitions) > 0 {
		return failedOffsetReset(operation, request, ResetConsumerGroupOffsetsResult{}, ErrorCodeInvalidRequest, fmt.Errorf("topic is required when partitions are specified"), false, false)
	}
	if err := validateOffsetResetMode(request); err != nil {
		return failedOffsetReset(operation, request, ResetConsumerGroupOffsetsResult{}, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureConsumerOffsetReset, operation, requestedOffsetResetTargets(request, OperationStatusFailed)[0].Target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOffsetReset(operation, request, ResetConsumerGroupOffsetsResult{}, code, err, retriable, unknown)
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (ResetConsumerGroupOffsetsResult, error) {
		return resetConsumerGroupOffsets(admin, request)
	})
	if err != nil {
		code, retriable := classifyKafkaError(err)
		return failedOffsetReset(operation, request, result, code, err, retriable, errors.Is(err, context.DeadlineExceeded))
	}
	result.Operation = completedOffsetReset(operation, result)
	return result, nil
}

func completedOffsetReset(operation string, reset ResetConsumerGroupOffsetsResult) OperationResult {
	status := OperationStatusSucceeded
	if reset.PreviewOnly {
		status = OperationStatusPreviewed
	}
	targets := offsetResetTargets(reset.GroupID, reset.Offsets, status, nil)
	return NewOperationResult(operation, targets)
}

func failedOffsetReset(operation string, request ResetConsumerGroupOffsetsRequest, reset ResetConsumerGroupOffsetsResult, code ErrorCode, cause error, retriable, outcomeUnknown bool) (ResetConsumerGroupOffsetsResult, error) {
	status := OperationStatusFailed
	if outcomeUnknown {
		status = OperationStatusOutcomeUnknown
	}
	targets := offsetResetTargets(reset.GroupID, reset.Offsets, status, nil)
	if len(targets) == 0 {
		targets = requestedOffsetResetTargets(request, status)
	}
	operationError := &OperationError{Code: code, Operation: operation, Retriable: retriable, OutcomeUnknown: outcomeUnknown, Err: cause}
	if len(targets) > 0 {
		operationError.Target = targets[0].Target
	}
	for idx := range targets {
		targetError := *operationError
		targetError.Target = targets[idx].Target
		targets[idx].Error = &targetError
	}
	reset.Operation = NewOperationResult(operation, targets)
	return reset, operationError
}

func requestedOffsetResetTargets(request ResetConsumerGroupOffsetsRequest, status OperationStatus) []TargetResult {
	if len(request.Partitions) == 0 {
		return []TargetResult{{Target: OperationTarget{Type: "consumer_group", Name: strings.TrimSpace(request.GroupID), Topic: strings.TrimSpace(request.Topic)}, Status: status}}
	}
	targets := make([]TargetResult, 0, len(request.Partitions))
	for _, partition := range request.Partitions {
		targets = append(targets, TargetResult{Target: OperationTarget{Type: "consumer_group_offset", Name: strings.TrimSpace(request.GroupID), Topic: strings.TrimSpace(request.Topic), Partition: partition, HasPartition: true}, Status: status})
	}
	return targets
}

func offsetResetTargets(groupID string, offsets []ConsumerGroupOffsetReset, status OperationStatus, operationError *OperationError) []TargetResult {
	targets := make([]TargetResult, 0, len(offsets))
	for _, offset := range offsets {
		targets = append(targets, TargetResult{
			Target: OperationTarget{Type: "consumer_group_offset", Name: groupID, Topic: offset.Topic, Partition: offset.Partition, HasPartition: true},
			Status: status,
			Error:  operationError,
		})
	}
	return targets
}

func validateOffsetResetMode(request ResetConsumerGroupOffsetsRequest) error {
	switch request.Mode {
	case OffsetResetEarliest, OffsetResetLatest:
		return nil
	case OffsetResetSpecific:
		if request.Offset < 0 {
			return fmt.Errorf("offset must be greater than or equal to zero")
		}
		return nil
	case OffsetResetTimestamp:
		if request.Timestamp.IsZero() {
			return fmt.Errorf("timestamp is required")
		}
		return nil
	default:
		return fmt.Errorf("unsupported offset reset mode: %s", request.Mode)
	}
}

func resetConsumerGroupOffsets(admin ConsumerGroupAdmin, request ResetConsumerGroupOffsetsRequest) (ResetConsumerGroupOffsetsResult, error) {
	currentOffsets, err := admin.ListConsumerGroupOffsets(request.GroupID)
	if err != nil {
		return ResetConsumerGroupOffsetsResult{}, err
	}

	resets, err := selectOffsetResetTargets(request, currentOffsets)
	if err != nil {
		return ResetConsumerGroupOffsetsResult{}, err
	}

	if err := resolveOffsetResetTargets(admin, request, resets); err != nil {
		return ResetConsumerGroupOffsetsResult{}, err
	}
	sort.Slice(resets, func(i, j int) bool {
		if resets[i].Topic == resets[j].Topic {
			return resets[i].Partition < resets[j].Partition
		}
		return resets[i].Topic < resets[j].Topic
	})

	result := ResetConsumerGroupOffsetsResult{
		GroupID:     request.GroupID,
		Mode:        request.Mode,
		PreviewOnly: request.PreviewOnly,
		Offsets:     resets,
	}
	if request.PreviewOnly {
		return result, nil
	}
	if err := ensureConsumerGroupOffsetsCanReset(admin, request.GroupID); err != nil {
		return result, err
	}
	if err := admin.AlterConsumerGroupOffsets(request.GroupID, resets); err != nil {
		return result, err
	}
	return result, nil
}

func ensureConsumerGroupOffsetsCanReset(admin ConsumerGroupAdmin, groupID string) error {
	groups, err := admin.ListConsumerGroups()
	if err != nil {
		return err
	}
	for _, group := range groups {
		if group.GroupID != groupID {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(group.State)) {
		case "", "dead", "empty":
			return nil
		default:
			return fmt.Errorf("consumer group %q is active with state %q", groupID, group.State)
		}
	}
	return fmt.Errorf("consumer group %q was not found", groupID)
}

func selectOffsetResetTargets(request ResetConsumerGroupOffsetsRequest, currentOffsets []GroupOffsetSummary) ([]ConsumerGroupOffsetReset, error) {
	currentByTarget := make(map[string]GroupOffsetSummary, len(currentOffsets))
	for _, current := range currentOffsets {
		currentByTarget[offsetTargetKey(current.Topic, current.Partition)] = current
	}

	targets := make([]ConsumerGroupOffsetReset, 0)
	addTarget := func(topic string, partition int32) {
		target := ConsumerGroupOffsetReset{
			GroupID:     request.GroupID,
			Topic:       topic,
			Partition:   partition,
			Current:     -1,
			LogEnd:      -1,
			LeaderEpoch: -1,
		}
		if current, ok := currentByTarget[offsetTargetKey(topic, partition)]; ok {
			target.Current = current.Current
			target.LogEnd = current.LogEnd
		}
		targets = append(targets, target)
	}

	topic := strings.TrimSpace(request.Topic)
	if len(request.Partitions) > 0 {
		for _, partition := range request.Partitions {
			addTarget(topic, partition)
		}
		return targets, nil
	}

	for _, current := range currentOffsets {
		if topic != "" && current.Topic != topic {
			continue
		}
		addTarget(current.Topic, current.Partition)
	}
	if len(targets) == 0 {
		if topic != "" {
			return nil, fmt.Errorf("consumer group %q has no committed offsets for topic %q", request.GroupID, topic)
		}
		return nil, fmt.Errorf("consumer group %q has no committed offsets", request.GroupID)
	}
	return targets, nil
}

func resolveOffsetResetTargets(admin ConsumerGroupAdmin, request ResetConsumerGroupOffsetsRequest, resets []ConsumerGroupOffsetReset) error {
	if request.Mode == OffsetResetSpecific {
		for idx := range resets {
			resets[idx].NewOffset = request.Offset
		}
		return fillResetLogEnd(admin, resets)
	}

	queryValue := int64(0)
	switch request.Mode {
	case OffsetResetEarliest:
		queryValue = sarama.OffsetOldest
	case OffsetResetLatest:
		queryValue = sarama.OffsetNewest
	case OffsetResetTimestamp:
		queryValue = request.Timestamp.UnixMilli()
	}

	query := make(map[string]map[int32]int64)
	for _, reset := range resets {
		if query[reset.Topic] == nil {
			query[reset.Topic] = make(map[int32]int64)
		}
		query[reset.Topic][reset.Partition] = queryValue
	}
	results, err := admin.ListOffsets(query)
	if err != nil {
		return err
	}
	for idx := range resets {
		partitionResult, ok := results[resets[idx].Topic][resets[idx].Partition]
		if !ok {
			return fmt.Errorf("offset lookup did not return %s partition %d", resets[idx].Topic, resets[idx].Partition)
		}
		if partitionResult.Offset < 0 {
			return fmt.Errorf("offset lookup did not find a valid offset for %s partition %d", resets[idx].Topic, resets[idx].Partition)
		}
		resets[idx].NewOffset = partitionResult.Offset
		resets[idx].LeaderEpoch = partitionResult.LeaderEpoch
		if partitionResult.Timestamp >= 0 {
			resets[idx].Timestamp = time.UnixMilli(partitionResult.Timestamp).UTC()
		}
		if request.Mode == OffsetResetLatest {
			resets[idx].LogEnd = partitionResult.Offset
		}
	}

	return fillResetLogEnd(admin, resets)
}

func fillResetLogEnd(admin ConsumerGroupAdmin, resets []ConsumerGroupOffsetReset) error {
	query := make(map[string]map[int32]int64)
	for _, reset := range resets {
		if reset.LogEnd >= 0 {
			continue
		}
		if query[reset.Topic] == nil {
			query[reset.Topic] = make(map[int32]int64)
		}
		query[reset.Topic][reset.Partition] = sarama.OffsetNewest
	}
	if len(query) == 0 {
		return nil
	}
	results, err := admin.ListOffsets(query)
	if err != nil {
		return err
	}
	for idx := range resets {
		if resets[idx].LogEnd >= 0 {
			continue
		}
		partitionResult, ok := results[resets[idx].Topic][resets[idx].Partition]
		if !ok {
			return fmt.Errorf("offset lookup did not return %s partition %d", resets[idx].Topic, resets[idx].Partition)
		}
		resets[idx].LogEnd = partitionResult.Offset
	}
	return nil
}

func offsetTargetKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}
