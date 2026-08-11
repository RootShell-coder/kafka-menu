package grpcapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type MessageService struct {
	clusters       ClusterService
	kafka          KafkaMessageOperator
	previews       DeleteRecordsPreviewCodec
	deleteManager  DeleteRecordsOperationManager
	produceManager ProduceOperationManager
	authorizer     KafkaMutationAuthorizer
}

type MessageServiceOptions struct {
	Clusters       ClusterService
	Kafka          KafkaMessageOperator
	Previews       DeleteRecordsPreviewCodec
	DeleteManager  DeleteRecordsOperationManager
	ProduceManager ProduceOperationManager
	Authorizer     KafkaMutationAuthorizer
}

func NewMessageService(options MessageServiceOptions) MessageService {
	return MessageService{clusters: options.Clusters, kafka: options.Kafka, previews: options.Previews, deleteManager: options.DeleteManager, produceManager: options.ProduceManager, authorizer: options.Authorizer}
}

func (s MessageService) PreviewDeleteRecords(ctx context.Context, request PreviewDeleteRecordsRequest) (DeleteRecordsResponse, error) {
	if s.kafka == nil || s.previews == nil {
		return DeleteRecordsResponse{}, fmt.Errorf("Kafka delete-records preview service is not configured")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DeleteRecordsResponse{}, err
	}
	coreRequest := kafka.DeleteRecordsRequest{Topic: request.Topic, PreviewOnly: true, Partitions: make([]kafka.DeleteRecordsPartitionRequest, 0, len(request.Partitions))}
	if s.authorizer == nil {
		return DeleteRecordsResponse{}, fmt.Errorf("delete-records authorizer is not configured")
	}
	if _, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "topic.delete_records", request.Topic); err != nil {
		return DeleteRecordsResponse{}, err
	}
	for _, partition := range request.Partitions {
		coreRequest.Partitions = append(coreRequest.Partitions, kafka.DeleteRecordsPartitionRequest{Partition: partition.Partition, BeforeOffset: partition.BeforeOffset})
	}
	result, operationErr := s.kafka.DeleteRecords(ctx, cluster, coreRequest)
	response := deleteRecordsResponseFromKafka(result)
	if operationErr != nil {
		return response, operationErr
	}
	response.PreviewToken, response.ExpiresAt, err = s.previews.Issue(ctx, cluster, result)
	return response, err
}

func (s MessageService) ApplyDeleteRecords(ctx context.Context, request ApplyDeleteRecordsRequest) (DurableOperation, error) {
	if s.kafka == nil || s.previews == nil || s.deleteManager == nil || s.authorizer == nil {
		return DurableOperation{}, fmt.Errorf("Kafka delete-records durable service is not configured")
	}
	if strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	coreRequest, err := s.previews.Verify(ctx, cluster, request.PreviewToken, request.ConfirmTopic)
	if err != nil {
		return DurableOperation{}, err
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "topic.delete_records", coreRequest.Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	coreRequest.PreviewOnly = false
	record, _, created, operationErr := s.deleteManager.SubmitDeleteRecords(ctx, identity, coreRequest)
	return durableOperationResult(record, created, operationErr)
}

func deleteRecordsResponseFromKafka(result kafka.DeleteRecordsResult) DeleteRecordsResponse {
	response := DeleteRecordsResponse{Result: operationResultFromKafka(result.Operation), Topic: result.Topic, Partitions: make([]DeleteRecordsBoundary, 0, len(result.Partitions))}
	for _, partition := range result.Partitions {
		response.Partitions = append(response.Partitions, DeleteRecordsBoundary{Partition: partition.Partition, CurrentOldest: partition.CurrentOldest, LogEnd: partition.LogEnd, BeforeOffset: partition.BeforeOffset})
	}
	return response
}

func (s MessageService) ProduceMessage(ctx context.Context, request ProduceMessageRequest) (DurableOperation, error) {
	if s.produceManager == nil || s.authorizer == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable message manager, authorizer and idempotency key are required")
	}
	_, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	message, err := kafkaProduceMessage(request)
	if err != nil {
		return DurableOperation{}, err
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "message.produce", message.Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.produceManager.SubmitProduceMessage(ctx, identity, message)
	return durableOperationResult(record, created, operationErr)
}

func (s MessageService) ProduceMessageBatch(ctx context.Context, request ProduceMessageBatchRequest) (DurableOperation, error) {
	if s.produceManager == nil || s.authorizer == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable message manager, authorizer and idempotency key are required")
	}
	_, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	messages := make([]kafka.ProduceMessageRequest, 0, len(request.Messages))
	for index, message := range request.Messages {
		mapped, err := kafkaProduceMessage(ProduceMessageRequest{
			Topic: message.Topic, Key: message.Key, Value: message.Value, Headers: message.Headers,
			Partition: message.Partition, Timestamp: message.Timestamp,
		})
		if err != nil {
			return DurableOperation{}, fmt.Errorf("message %d: %w", index+1, err)
		}
		if _, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "message.produce", mapped.Topic); err != nil {
			return DurableOperation{}, err
		}
		messages = append(messages, mapped)
	}
	if len(messages) == 0 {
		return DurableOperation{}, fmt.Errorf("at least one message is required")
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "message.produce", messages[0].Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.produceManager.SubmitProduceMessageBatch(ctx, identity, kafka.ProduceMessageBatchRequest{Messages: messages})
	return durableOperationResult(record, created, operationErr)
}

func kafkaProduceMessage(request ProduceMessageRequest) (kafka.ProduceMessageRequest, error) {
	partition := int32(-1)
	if request.Partition != nil {
		partition = *request.Partition
	}
	headers := make(map[string][]byte, len(request.Headers))
	for _, header := range request.Headers {
		if strings.TrimSpace(header.Key) == "" {
			return kafka.ProduceMessageRequest{}, fmt.Errorf("header key is required")
		}
		if _, exists := headers[header.Key]; exists {
			return kafka.ProduceMessageRequest{}, fmt.Errorf("header key %q is duplicated", header.Key)
		}
		headers[header.Key] = append([]byte(nil), header.Value...)
	}
	return kafka.ProduceMessageRequest{
		Topic: request.Topic, Key: append([]byte(nil), request.Key...), Value: append([]byte(nil), request.Value...),
		Headers: headers, Partition: partition, Timestamp: request.Timestamp,
	}, nil
}
