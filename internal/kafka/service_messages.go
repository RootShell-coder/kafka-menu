package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const maxMessageReadDuration = 30 * time.Second

func (s Service) ProduceMessage(ctx context.Context, cfg ClusterConfig, request ProduceMessageRequest) (ProduceMessageResult, error) {
	const operation = "message.produce"
	target := OperationTarget{Type: "topic", Name: strings.TrimSpace(request.Topic)}
	if request.Partition >= 0 {
		target.Partition = request.Partition
		target.HasPartition = true
	}
	if err := cfg.Validate(); err != nil {
		return failedProduceMessage(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	policy, _ := cfg.EffectiveProducePolicy()
	if err := validateProduceMessageRequest(request); err != nil {
		return failedProduceMessage(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateProducePartitionMode(policy, request.Partition >= 0); err != nil {
		return failedProduceMessage(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if size := producePayloadBytes(request); size > policy.MaxRecordBytes {
		return failedProduceMessage(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("record payload is %d bytes and exceeds the server limit of %d bytes", size, policy.MaxRecordBytes), false, false)
	} else if size > policy.MaxRequestBytes {
		return failedProduceMessage(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("request payload is %d bytes and exceeds the server limit of %d bytes", size, policy.MaxRequestBytes), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureMessageProduce, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedProduceMessage(operation, target, code, err, retriable, unknown)
	}

	producerFactory, ok := s.factory.(ProducerFactory)
	if !ok {
		return failedProduceMessage(operation, target, ErrorCodeInternal, fmt.Errorf("kafka producer is not available"), false, false)
	}

	result, err := executeBounded(ctx, s, cfg, func() (ProduceMessageResult, error) {
		producer, err := producerFactory.NewProducer(cfg, request.Partition >= 0)
		if err != nil {
			return ProduceMessageResult{}, fmt.Errorf("create kafka producer: %w", err)
		}
		defer producer.Close()
		return producer.SendMessage(request)
	})
	if err != nil {
		code, retriable := classifyKafkaError(err)
		return failedProduceMessage(operation, target, code, err, retriable, errors.Is(err, context.DeadlineExceeded))
	}
	target.Partition = result.Partition
	target.HasPartition = true
	result.Operation = completedOperation(operation, target, false)
	return result, nil
}

func (s Service) ProduceMessageBatch(ctx context.Context, cfg ClusterConfig, request ProduceMessageBatchRequest) (ProduceMessageBatchResult, error) {
	const operation = "message.produce_batch"
	if err := cfg.Validate(); err != nil {
		result, resultErr := failedTargetOperation(operation, nil, ErrorCodeInvalidRequest, err, false, false)
		return ProduceMessageBatchResult{Operation: result}, resultErr
	}
	policy, _ := cfg.EffectiveProducePolicy()
	if len(request.Messages) == 0 || len(request.Messages) > 100 {
		result, resultErr := failedTargetOperation(operation, nil, ErrorCodeInvalidRequest, fmt.Errorf("batch must contain between 1 and 100 messages"), false, false)
		return ProduceMessageBatchResult{Operation: result}, resultErr
	}
	targets := make([]OperationTarget, 0, len(request.Messages))
	totalBytes := 0
	manualPartition := request.Messages[0].Partition >= 0
	if err := validateProducePartitionMode(policy, manualPartition); err != nil {
		result, resultErr := failedTargetOperation(operation, nil, ErrorCodeInvalidRequest, err, false, false)
		return ProduceMessageBatchResult{Operation: result}, resultErr
	}
	for index, message := range request.Messages {
		target := OperationTarget{Type: "message", Name: fmt.Sprintf("%s#%d", strings.TrimSpace(message.Topic), index+1)}
		if message.Partition >= 0 {
			target.Partition = message.Partition
			target.HasPartition = true
		}
		targets = append(targets, target)
		if err := validateProduceMessageRequest(message); err != nil {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("message %d: %w", index+1, err), false, false)
			return ProduceMessageBatchResult{Operation: result}, resultErr
		}
		if (message.Partition >= 0) != manualPartition {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("all batch messages must use either explicit or automatic partitioning"), false, false)
			return ProduceMessageBatchResult{Operation: result}, resultErr
		}
		messageBytes := producePayloadBytes(message)
		if messageBytes > policy.MaxRecordBytes {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("message %d payload is %d bytes and exceeds the server record limit of %d bytes", index+1, messageBytes, policy.MaxRecordBytes), false, false)
			return ProduceMessageBatchResult{Operation: result}, resultErr
		}
		totalBytes += messageBytes
		if totalBytes > policy.MaxRequestBytes {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("batch payload is %d bytes and exceeds the server request limit of %d bytes", totalBytes, policy.MaxRequestBytes), false, false)
			return ProduceMessageBatchResult{Operation: result}, resultErr
		}
	}
	if err := s.requireFeature(ctx, cfg, FeatureMessageProduce, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		result, resultErr := failedTargetOperation(operation, targets, code, err, retriable, unknown)
		return ProduceMessageBatchResult{Operation: result}, resultErr
	}
	producerFactory, ok := s.factory.(ProducerFactory)
	if !ok {
		result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInternal, fmt.Errorf("Kafka producer is not available"), false, false)
		return ProduceMessageBatchResult{Operation: result}, resultErr
	}
	result, err := executeBounded(ctx, s, cfg, func() (ProduceMessageBatchResult, error) {
		producer, err := producerFactory.NewProducer(cfg, manualPartition)
		if err != nil {
			return ProduceMessageBatchResult{}, fmt.Errorf("create Kafka producer: %w", err)
		}
		defer producer.Close()
		messageResults := make([]ProduceMessageResult, len(request.Messages))
		targetResults := make([]TargetResult, 0, len(request.Messages))
		for index, message := range request.Messages {
			produced, sendErr := producer.SendMessage(message)
			messageResults[index] = produced
			target := targets[index]
			if sendErr == nil {
				target.Partition = produced.Partition
				target.HasPartition = true
				targetResults = append(targetResults, TargetResult{Target: target, Status: OperationStatusSucceeded})
				continue
			}
			code, retriable := classifyKafkaError(sendErr)
			opErr := &OperationError{Code: code, Operation: operation, Target: target, Retriable: retriable, Err: sendErr}
			targetResults = append(targetResults, TargetResult{Target: target, Status: OperationStatusFailed, Error: opErr})
		}
		return ProduceMessageBatchResult{Operation: NewOperationResult(operation, targetResults), Messages: messageResults}, nil
	})
	if err != nil {
		operationResult, resultErr := failedExecutedWrite(operation, targets, err)
		return ProduceMessageBatchResult{Operation: operationResult}, resultErr
	}
	if result.Operation.Status == OperationStatusFailed || result.Operation.Status == OperationStatusPartial {
		return result, &OperationError{Code: ErrorCodePartial, Operation: operation, Err: fmt.Errorf("one or more messages failed")}
	}
	return result, nil
}

func validateProducePartitionMode(policy ProducePolicy, manual bool) error {
	if policy.Partitioner == ProducePartitionerManual && !manual {
		return fmt.Errorf("cluster produce policy requires an explicit partition")
	}
	return nil
}

func validateProduceMessageRequest(request ProduceMessageRequest) error {
	if strings.TrimSpace(request.Topic) == "" {
		return fmt.Errorf("topic name is required")
	}
	if request.Partition < -1 {
		return fmt.Errorf("partition must be -1 or greater")
	}
	for key := range request.Headers {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("header key is required")
		}
	}
	return nil
}

func failedProduceMessage(operation string, target OperationTarget, code ErrorCode, cause error, retriable, outcomeUnknown bool) (ProduceMessageResult, error) {
	result, err := failedOperation(operation, target, code, cause, retriable, outcomeUnknown)
	return ProduceMessageResult{Operation: result}, err
}

func (s Service) ReadMessages(ctx context.Context, cfg ClusterConfig, request ReadMessagesRequest) ([]MessageRecord, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	normalized, err := normalizeReadMessagesRequest(request)
	if err != nil {
		return nil, err
	}

	readerFactory, ok := s.factory.(MessageReaderFactory)
	if !ok {
		return nil, fmt.Errorf("kafka message reader is not available")
	}

	readCtx, cancel := context.WithTimeout(ctx, messageReadDuration(cfg.Timeout))
	defer cancel()
	result, err := executeBoundedContext(readCtx, s, cfg, func(boundedCtx context.Context) ([]MessageRecord, error) {
		reader, err := readerFactory.NewMessageReader(cfg)
		if err != nil {
			return nil, fmt.Errorf("create kafka message reader: %w", err)
		}
		defer reader.Close()
		return reader.ReadMessages(boundedCtx, normalized)
	})
	if err != nil {
		return nil, fmt.Errorf("read kafka messages: %w", err)
	}
	return result, nil
}

func messageReadDuration(clusterTimeout time.Duration) time.Duration {
	if clusterTimeout <= 0 || clusterTimeout > maxMessageReadDuration {
		return maxMessageReadDuration
	}
	return clusterTimeout
}

func normalizeReadMessagesRequest(request ReadMessagesRequest) (ReadMessagesRequest, error) {
	request.Topic = strings.TrimSpace(request.Topic)
	if request.Topic == "" {
		return ReadMessagesRequest{}, fmt.Errorf("topic name is required")
	}
	if request.Partition < 0 {
		return ReadMessagesRequest{}, fmt.Errorf("partition must be greater than or equal to zero")
	}
	if request.Start == "" {
		request.Start = MessageReadFromOffset
	}
	switch request.Start {
	case MessageReadFromOffset:
		if request.Offset < 0 {
			return ReadMessagesRequest{}, fmt.Errorf("offset must be greater than or equal to zero")
		}
	case MessageReadFromTimestamp:
		if request.Timestamp.IsZero() {
			return ReadMessagesRequest{}, fmt.Errorf("timestamp is required")
		}
	case MessageReadFromLatest, MessageReadFromOldest:
	default:
		return ReadMessagesRequest{}, fmt.Errorf("unsupported message read start: %s", request.Start)
	}
	if request.Limit <= 0 {
		request.Limit = 50
	}
	if request.Limit > 500 {
		request.Limit = 500
	}
	if request.MaxBytes <= 0 {
		request.MaxBytes = 1024 * 1024
	}
	if request.MaxBytes > 10*1024*1024 {
		request.MaxBytes = 10 * 1024 * 1024
	}
	return request, nil
}
