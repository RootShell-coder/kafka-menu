package grpcapi

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type ClusterFeatureService struct {
	clusters   ClusterService
	kafka      KafkaClusterFeatureOperator
	manager    ReassignmentOperationManager
	authorizer KafkaMutationAuthorizer
	previews   ClusterFeaturePreviewCodec
}
type ClusterFeatureServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaClusterFeatureOperator
	Manager    ReassignmentOperationManager
	Authorizer KafkaMutationAuthorizer
	Previews   ClusterFeaturePreviewCodec
}

func NewClusterFeatureService(options ClusterFeatureServiceOptions) ClusterFeatureService {
	return ClusterFeatureService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, authorizer: options.Authorizer, previews: options.Previews}
}

func (s ClusterFeatureService) PreviewUpdateFeatures(ctx context.Context, request PreviewUpdateFeaturesRequest) (ClusterFeatureUpdatePlan, error) {
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	if s.kafka == nil || s.authorizer == nil || s.previews == nil {
		return ClusterFeatureUpdatePlan{}, fmt.Errorf("cluster feature preview service is not configured")
	}
	if stored.ID == "" {
		stored = storage.Cluster{ID: cluster.ID, Name: cluster.Name, ReadOnly: cluster.ReadOnly, Enabled: true}
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "cluster.update_features", "")
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	identity.ClusterID, identity.ClusterName = stored.ID, stored.Name
	updates := make([]kafka.ClusterFeatureUpdate, 0, len(request.Updates))
	for _, item := range request.Updates {
		if item.TargetLevel < 0 || item.TargetLevel > 32767 {
			return ClusterFeatureUpdatePlan{}, fmt.Errorf("target level is out of range")
		}
		updates = append(updates, kafka.ClusterFeatureUpdate{Name: item.Name, MaxVersionLevel: int16(item.TargetLevel), AllowDowngrade: item.AllowDowngrade})
	}
	plan, err := s.kafka.PlanClusterFeatureUpdates(ctx, cluster, updates)
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	token, expiresAt, err := s.previews.Issue(ctx, identity, plan)
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	return clusterFeaturePlanFromKafka(plan, token, expiresAt), nil
}

func (s ClusterFeatureService) ApplyUpdateFeatures(ctx context.Context, request ApplyUpdateFeaturesRequest) (DurableOperation, error) {
	if request.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil || s.authorizer == nil || s.previews == nil {
		return DurableOperation{}, fmt.Errorf("durable cluster feature service is not configured")
	}
	if stored.ID == "" {
		stored = storage.Cluster{ID: cluster.ID, Name: cluster.Name, ReadOnly: cluster.ReadOnly, Enabled: true}
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, "cluster.update_features", "")
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	plan, err := s.previews.Verify(ctx, identity, request.PreviewToken)
	if err != nil {
		return DurableOperation{}, err
	}
	if request.Confirmation != grpcClusterFeatureConfirmation(plan) {
		return DurableOperation{}, fmt.Errorf("confirmation does not match preview")
	}
	record, created, operationErr := s.manager.SubmitClusterFeatureUpdates(ctx, identity, plan)
	return durableOperationResult(record, created, operationErr)
}

func clusterFeaturePlanFromKafka(plan kafka.ClusterFeatureUpdatePlan, token string, expiresAt time.Time) ClusterFeatureUpdatePlan {
	response := ClusterFeatureUpdatePlan{Epoch: plan.Epoch, PreviewToken: token, ExpiresAt: expiresAt, Confirmation: grpcClusterFeatureConfirmation(plan)}
	for _, item := range plan.Updates {
		response.Updates = append(response.Updates, ClusterFeaturePlannedUpdate{Name: item.Name, SupportedMin: int32(item.SupportedMin), SupportedMax: int32(item.SupportedMax), CurrentFinalized: int32(item.CurrentFinalized), TargetLevel: int32(item.TargetLevel), AllowDowngrade: item.AllowDowngrade})
	}
	return response
}
func grpcClusterFeatureConfirmation(plan kafka.ClusterFeatureUpdatePlan) string {
	updates := append([]kafka.ClusterFeaturePlannedUpdate(nil), plan.Updates...)
	sort.Slice(updates, func(i, j int) bool { return updates[i].Name < updates[j].Name })
	parts := make([]string, len(updates))
	for i, item := range updates {
		parts[i] = fmt.Sprintf("%s=%d", item.Name, item.TargetLevel)
	}
	return fmt.Sprintf("UPDATE FEATURES epoch=%d %s", plan.Epoch, strings.Join(parts, ","))
}
