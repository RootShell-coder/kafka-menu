package grpcapi

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type QuotaService struct {
	clusters   ClusterService
	kafka      KafkaQuotaOperator
	manager    QuotaOperationManager
	authorizer KafkaMutationAuthorizer
}

type QuotaServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaQuotaOperator
	Manager    QuotaOperationManager
	Authorizer KafkaMutationAuthorizer
}

func NewQuotaService(options QuotaServiceOptions) QuotaService {
	return QuotaService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, authorizer: options.Authorizer}
}

func (s QuotaService) ListClientQuotas(ctx context.Context, request ListClientQuotasRequest) (ListClientQuotasResponse, error) {
	if s.kafka == nil {
		return ListClientQuotasResponse{}, fmt.Errorf("Kafka quota operator is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListClientQuotasResponse{}, err
	}
	quotas, err := s.kafka.ListClientQuotas(ctx, cluster)
	if err != nil {
		return ListClientQuotasResponse{}, fmt.Errorf("list client quotas: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.ClientQuota, 0, len(quotas))
	for _, quota := range quotas {
		if filter == "" || strings.Contains(strings.ToLower(quota.Entity+"\x00"+quota.ConfigKey), filter) {
			filtered = append(filtered, quota)
		}
	}
	field, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"entity": {}, "config": {}, "value": {}}, "entity")
	if err != nil {
		return ListClientQuotasResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch field {
		case "config":
			comparison = strings.Compare(filtered[i].ConfigKey, filtered[j].ConfigKey)
		case "value":
			if filtered[i].Value < filtered[j].Value {
				comparison = -1
			} else if filtered[i].Value > filtered[j].Value {
				comparison = 1
			}
		default:
			comparison = strings.Compare(filtered[i].Entity, filtered[j].Entity)
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListClientQuotasResponse{}, err
	}
	response := ListClientQuotasResponse{Quotas: make([]ClientQuota, 0, end-start), Page: page}
	for _, quota := range filtered[start:end] {
		row := ClientQuota{Entity: quota.Entity, ConfigKey: quota.ConfigKey, Value: quota.Value}
		for _, component := range quota.Components {
			row.Components = append(row.Components, ClientQuotaEntityComponent{Type: component.Type, Match: component.Match, Name: component.Name})
		}
		response.Quotas = append(response.Quotas, row)
	}
	return response, nil
}

func (s QuotaService) PreviewAlterClientQuota(ctx context.Context, request PreviewAlterClientQuotaRequest) (OperationResult, error) {
	cluster, _, _, core, err := s.authorizeMutation(ctx, request)
	if err != nil {
		return OperationResult{}, err
	}
	core.ValidateOnly = true
	result, operationErr := s.kafka.AlterClientQuota(ctx, cluster, core)
	return operationResultFromKafka(result), operationErr
}

func (s QuotaService) ApplyAlterClientQuota(ctx context.Context, request ApplyAlterClientQuotaRequest) (DurableOperation, error) {
	if s.manager == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable quota manager and idempotency key are required")
	}
	_, stored, identity, core, err := s.authorizeMutation(ctx, request.PreviewAlterClientQuotaRequest)
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitAlterClientQuota(ctx, identity, core)
	return durableOperationResult(record, created, operationErr)
}

func (s QuotaService) authorizeMutation(ctx context.Context, request PreviewAlterClientQuotaRequest) (kafka.ClusterConfig, storage.Cluster, operations.RequestIdentity, kafka.AlterClientQuotaRequest, error) {
	if s.kafka == nil || s.authorizer == nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, kafka.AlterClientQuotaRequest{}, fmt.Errorf("Kafka quota operator and mutation authorizer are required")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, kafka.AlterClientQuotaRequest{}, err
	}
	capability := "quota.update"
	if request.Remove {
		capability = "quota.delete"
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, "")
	entity := make([]kafka.ClientQuotaEntityComponent, 0, len(request.Entity))
	for _, component := range request.Entity {
		entity = append(entity, kafka.ClientQuotaEntityComponent{Type: component.Type, Match: component.Match, Name: component.Name})
	}
	core := kafka.AlterClientQuotaRequest{Entity: entity, ConfigKey: request.ConfigKey, Value: request.Value, Remove: request.Remove}
	return cluster, stored, identity, core, err
}
