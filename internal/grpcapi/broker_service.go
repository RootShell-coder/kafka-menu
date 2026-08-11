package grpcapi

import (
	"context"
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type BrokerService struct {
	clusters   ClusterService
	kafka      KafkaBrokerOperator
	manager    BrokerOperationManager
	authorizer KafkaMutationAuthorizer
}

type BrokerServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaBrokerOperator
	Manager    BrokerOperationManager
	Authorizer KafkaMutationAuthorizer
}

func NewBrokerService(options BrokerServiceOptions) BrokerService {
	return BrokerService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, authorizer: options.Authorizer}
}

func (s BrokerService) PreviewAlterBrokerConfigs(ctx context.Context, request PreviewAlterBrokerConfigsRequest) (OperationResult, error) {
	if s.kafka == nil {
		return OperationResult{}, fmt.Errorf("Kafka broker operator is not configured")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return OperationResult{}, err
	}
	if s.authorizer == nil {
		return OperationResult{}, fmt.Errorf("broker mutation authorizer is not configured")
	}
	if _, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "broker.alter_config", ""); err != nil {
		return OperationResult{}, err
	}
	result, operationErr := s.kafka.AlterBrokerConfigs(ctx, cluster, kafka.AlterBrokerConfigsRequest{BrokerIDs: request.BrokerIDs, Set: request.Set, Delete: request.Delete, ValidateOnly: true})
	return operationResultFromKafka(result), operationErr
}

func (s BrokerService) ApplyAlterBrokerConfigs(ctx context.Context, request ApplyAlterBrokerConfigsRequest) (DurableOperation, error) {
	if s.manager == nil || s.authorizer == nil {
		return DurableOperation{}, fmt.Errorf("durable broker operation manager and authorizer are required")
	}
	if strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	_, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "broker.alter_config", "")
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitBrokerConfigs(ctx, identity, kafka.AlterBrokerConfigsRequest{BrokerIDs: request.BrokerIDs, Set: request.Set, Delete: request.Delete})
	return durableOperationResult(record, created, operationErr)
}

func operationResultFromKafka(result kafka.OperationResult) OperationResult {
	response := OperationResult{Operation: result.Operation, Status: string(result.Status), Targets: []OperationTargetResult{}}
	for _, item := range result.Targets {
		target := OperationTargetResult{Type: item.Target.Type, Name: item.Target.Name, Topic: item.Target.Topic, Status: string(item.Status)}
		if item.Target.HasPartition {
			value := item.Target.Partition
			target.Partition = &value
		}
		if item.Error != nil {
			target.Error = &OperationError{Code: string(item.Error.Code), Message: item.Error.Error(), Retriable: item.Error.Retriable, OutcomeUnknown: item.Error.OutcomeUnknown}
		}
		response.Targets = append(response.Targets, target)
	}
	return response
}
