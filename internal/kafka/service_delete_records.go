package kafka

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

func (s Service) DeleteRecords(ctx context.Context, cfg ClusterConfig, request DeleteRecordsRequest) (DeleteRecordsResult, error) {
	const operation = "topic.delete_records"
	request.Topic = strings.TrimSpace(request.Topic)
	targets, err := validateDeleteRecordsRequest(request)
	if err != nil {
		return failedDeleteRecords(operation, request, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := cfg.Validate(); err != nil {
		return failedDeleteRecords(operation, request, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureTopicDeleteRecords, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedDeleteRecords(operation, request, targets, code, err, retriable, unknown)
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (DeleteRecordsResult, error) {
		preview, err := previewDeleteRecords(admin, request)
		if err != nil {
			return DeleteRecordsResult{}, err
		}
		if !request.PreviewOnly {
			if err := admin.DeleteRecords(request); err != nil {
				return preview, err
			}
		}
		return preview, nil
	})
	if err != nil {
		code, retriable := classifyKafkaError(err)
		return failedDeleteRecords(operation, request, targets, code, err, retriable, false)
	}
	status := OperationStatusSubmitted
	if request.PreviewOnly {
		status = OperationStatusPreviewed
	}
	result.Operation = targetOperationResult(operation, targets, status)
	return result, nil
}

func validateDeleteRecordsRequest(request DeleteRecordsRequest) ([]OperationTarget, error) {
	if strings.TrimSpace(request.Topic) == "" {
		return nil, fmt.Errorf("topic is required")
	}
	if len(request.Partitions) == 0 {
		return nil, fmt.Errorf("at least one partition deletion boundary is required")
	}
	seen := make(map[int32]struct{}, len(request.Partitions))
	targets := make([]OperationTarget, 0, len(request.Partitions))
	for _, partition := range request.Partitions {
		if partition.Partition < 0 || partition.BeforeOffset < 0 {
			return targets, fmt.Errorf("partition and before offset must be zero or greater")
		}
		if _, ok := seen[partition.Partition]; ok {
			return targets, fmt.Errorf("partition %d is listed more than once", partition.Partition)
		}
		seen[partition.Partition] = struct{}{}
		targets = append(targets, OperationTarget{Type: "topic_partition_records", Topic: strings.TrimSpace(request.Topic), Partition: partition.Partition, HasPartition: true})
	}
	return targets, nil
}

func previewDeleteRecords(admin AdminClient, request DeleteRecordsRequest) (DeleteRecordsResult, error) {
	query := map[string]map[int32]int64{request.Topic: {}}
	for _, partition := range request.Partitions {
		query[request.Topic][partition.Partition] = sarama.OffsetOldest
	}
	oldest, err := admin.ListOffsets(query)
	if err != nil {
		return DeleteRecordsResult{}, err
	}
	for partition := range query[request.Topic] {
		query[request.Topic][partition] = sarama.OffsetNewest
	}
	newest, err := admin.ListOffsets(query)
	if err != nil {
		return DeleteRecordsResult{}, err
	}
	result := DeleteRecordsResult{Topic: request.Topic, PreviewOnly: request.PreviewOnly}
	for _, boundary := range request.Partitions {
		currentOldest, ok := oldest[request.Topic][boundary.Partition]
		if !ok {
			return DeleteRecordsResult{}, fmt.Errorf("oldest offset is unavailable for %s[%d]", request.Topic, boundary.Partition)
		}
		logEnd, ok := newest[request.Topic][boundary.Partition]
		if !ok {
			return DeleteRecordsResult{}, fmt.Errorf("log end offset is unavailable for %s[%d]", request.Topic, boundary.Partition)
		}
		if boundary.BeforeOffset < currentOldest.Offset || boundary.BeforeOffset > logEnd.Offset {
			return DeleteRecordsResult{}, fmt.Errorf("delete boundary %d for %s[%d] must be between oldest %d and log end %d", boundary.BeforeOffset, request.Topic, boundary.Partition, currentOldest.Offset, logEnd.Offset)
		}
		result.Partitions = append(result.Partitions, DeleteRecordsPartitionResult{Partition: boundary.Partition, CurrentOldest: currentOldest.Offset, LogEnd: logEnd.Offset, BeforeOffset: boundary.BeforeOffset})
	}
	sort.Slice(result.Partitions, func(i, j int) bool { return result.Partitions[i].Partition < result.Partitions[j].Partition })
	return result, nil
}

func failedDeleteRecords(operation string, request DeleteRecordsRequest, targets []OperationTarget, code ErrorCode, cause error, retriable, unknown bool) (DeleteRecordsResult, error) {
	if len(targets) == 0 {
		targets = []OperationTarget{{Type: "topic", Name: request.Topic}}
	}
	result, err := failedTargetOperation(operation, targets, code, cause, retriable, unknown)
	return DeleteRecordsResult{Operation: result, Topic: request.Topic, PreviewOnly: request.PreviewOnly}, err
}
