package grpcapi

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type TopicService struct {
	clusters   ClusterService
	kafka      KafkaTopicOperator
	manager    TopicOperationManager
	authorizer KafkaMutationAuthorizer
}

type TopicServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaTopicOperator
	Manager    TopicOperationManager
	Authorizer KafkaMutationAuthorizer
}

func NewTopicService(options TopicServiceOptions) TopicService {
	return TopicService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, authorizer: options.Authorizer}
}

func (s TopicService) PreviewCreateTopic(ctx context.Context, request PreviewCreateTopicRequest) (OperationResult, error) {
	core, cluster, _, _, err := s.createRequest(ctx, request)
	if err != nil {
		return OperationResult{}, err
	}
	core.ValidateOnly = true
	result, operationErr := s.kafka.CreateTopic(ctx, cluster, core)
	return operationResultFromKafka(result), operationErr
}

func (s TopicService) ApplyCreateTopic(ctx context.Context, request ApplyCreateTopicRequest) (DurableOperation, error) {
	core, _, stored, identity, err := s.createRequest(ctx, request.PreviewCreateTopicRequest)
	if err != nil {
		return DurableOperation{}, err
	}
	return s.submit(ctx, stored, identity, request.IdempotencyKey, func(identity operations.RequestIdentity) (storage.OperationRecord, bool, error) {
		record, _, created, submitErr := s.manager.SubmitCreateTopic(ctx, identity, core)
		return record, created, submitErr
	})
}

func (s TopicService) DeleteTopic(ctx context.Context, request DeleteTopicRequest) (DurableOperation, error) {
	if request.Confirmation != request.Name {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match topic name")
	}
	stored, identity, err := s.authorize(ctx, request.Cluster, "topic.delete", request.Name)
	if err != nil {
		return DurableOperation{}, err
	}
	return s.submit(ctx, stored, identity, request.IdempotencyKey, func(identity operations.RequestIdentity) (storage.OperationRecord, bool, error) {
		record, _, created, submitErr := s.manager.SubmitDeleteTopic(ctx, identity, kafka.DeleteTopicRequest{Name: request.Name})
		return record, created, submitErr
	})
}

func (s TopicService) PreviewCreatePartitions(ctx context.Context, request PreviewCreatePartitionsRequest) (OperationResult, error) {
	cluster, _, _, err := s.authorizeWithConfig(ctx, request.Cluster, "topic.manage_partitions", request.Name)
	if err != nil {
		return OperationResult{}, err
	}
	result, operationErr := s.kafka.CreatePartitions(ctx, cluster, kafka.CreatePartitionsRequest{Name: request.Name, TotalPartitions: request.TotalPartitions, ValidateOnly: true})
	return operationResultFromKafka(result), operationErr
}

func (s TopicService) ApplyCreatePartitions(ctx context.Context, request ApplyCreatePartitionsRequest) (DurableOperation, error) {
	stored, identity, err := s.authorize(ctx, request.Cluster, "topic.manage_partitions", request.Name)
	if err != nil {
		return DurableOperation{}, err
	}
	return s.submit(ctx, stored, identity, request.IdempotencyKey, func(identity operations.RequestIdentity) (storage.OperationRecord, bool, error) {
		record, _, created, submitErr := s.manager.SubmitCreatePartitions(ctx, identity, kafka.CreatePartitionsRequest{Name: request.Name, TotalPartitions: request.TotalPartitions})
		return record, created, submitErr
	})
}

func (s TopicService) PreviewAlterTopicConfigs(ctx context.Context, request PreviewAlterTopicConfigsRequest) (OperationResult, error) {
	cluster, _, _, err := s.authorizeWithConfig(ctx, request.Cluster, "topic.alter_config", request.Name)
	if err != nil {
		return OperationResult{}, err
	}
	result, operationErr := s.kafka.AlterTopicConfigs(ctx, cluster, kafka.AlterTopicConfigsRequest{Name: request.Name, Configs: request.Set, DeleteKeys: request.Delete, ValidateOnly: true})
	return operationResultFromKafka(result), operationErr
}

func (s TopicService) ApplyAlterTopicConfigs(ctx context.Context, request ApplyAlterTopicConfigsRequest) (DurableOperation, error) {
	stored, identity, err := s.authorize(ctx, request.Cluster, "topic.alter_config", request.Name)
	if err != nil {
		return DurableOperation{}, err
	}
	return s.submit(ctx, stored, identity, request.IdempotencyKey, func(identity operations.RequestIdentity) (storage.OperationRecord, bool, error) {
		record, _, created, submitErr := s.manager.SubmitAlterTopicConfigs(ctx, identity, kafka.AlterTopicConfigsRequest{Name: request.Name, Configs: request.Set, DeleteKeys: request.Delete})
		return record, created, submitErr
	})
}

func (s TopicService) createRequest(ctx context.Context, request PreviewCreateTopicRequest) (kafka.CreateTopicRequest, kafka.ClusterConfig, storage.Cluster, operations.RequestIdentity, error) {
	if request.ReplicationFactor > math.MaxInt16 || request.ReplicationFactor < math.MinInt16 {
		return kafka.CreateTopicRequest{}, kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, fmt.Errorf("replication factor is out of range")
	}
	cluster, stored, identity, err := s.authorizeWithConfig(ctx, request.Cluster, "topic.create", request.Name)
	return kafka.CreateTopicRequest{Name: request.Name, Partitions: request.Partitions, ReplicationFactor: int16(request.ReplicationFactor), Configs: request.Configs}, cluster, stored, identity, err
}

func (s TopicService) authorize(ctx context.Context, ref ClusterRef, capability, topic string) (storage.Cluster, operations.RequestIdentity, error) {
	_, stored, identity, err := s.authorizeWithConfig(ctx, ref, capability, topic)
	return stored, identity, err
}

func (s TopicService) authorizeWithConfig(ctx context.Context, ref ClusterRef, capability, topic string) (kafka.ClusterConfig, storage.Cluster, operations.RequestIdentity, error) {
	if s.kafka == nil || s.authorizer == nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, fmt.Errorf("Kafka topic operator and mutation authorizer are required")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, ref)
	if err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, err
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, topic)
	return cluster, stored, identity, err
}

func (s TopicService) submit(ctx context.Context, stored storage.Cluster, identity operations.RequestIdentity, key string, execute func(operations.RequestIdentity) (storage.OperationRecord, bool, error)) (DurableOperation, error) {
	if s.manager == nil {
		return DurableOperation{}, fmt.Errorf("durable topic operation manager is required")
	}
	if strings.TrimSpace(key) == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, key
	record, created, err := execute(identity)
	return durableOperationFromStorage(record, created), err
}
