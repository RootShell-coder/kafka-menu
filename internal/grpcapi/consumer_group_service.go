package grpcapi

import (
	"context"
	"fmt"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
	"sort"
	"strings"
	"time"
)

type ConsumerGroupService struct {
	clusters   ClusterService
	kafka      KafkaConsumerGroupOperator
	manager    ReassignmentOperationManager
	authorizer KafkaMutationAuthorizer
	previews   ConsumerOffsetResetPreviewCodec
}
type ConsumerGroupServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaConsumerGroupOperator
	Manager    ReassignmentOperationManager
	Authorizer KafkaMutationAuthorizer
	Previews   ConsumerOffsetResetPreviewCodec
}

func NewConsumerGroupService(o ConsumerGroupServiceOptions) ConsumerGroupService {
	return ConsumerGroupService{clusters: o.Clusters, kafka: o.Kafka, manager: o.Manager, authorizer: o.Authorizer, previews: o.Previews}
}

func (s ConsumerGroupService) PreviewOffsetReset(ctx context.Context, input PreviewConsumerOffsetResetRequest) (ConsumerOffsetResetPlan, error) {
	cfg, stored, identity, err := s.authorize(ctx, input.Cluster, "consumer_group.offset_reset", input.GroupID)
	if err != nil {
		return ConsumerOffsetResetPlan{}, err
	}
	if s.kafka == nil || s.previews == nil {
		return ConsumerOffsetResetPlan{}, fmt.Errorf("consumer offset preview service is not configured")
	}
	request := kafka.ResetConsumerGroupOffsetsRequest{GroupID: strings.TrimSpace(input.GroupID), Topic: strings.TrimSpace(input.Topic), Partitions: append([]int32(nil), input.Partitions...), Mode: kafka.OffsetResetMode(input.Mode), Offset: input.Offset, Timestamp: input.Timestamp, PreviewOnly: true}
	preview, err := s.kafka.ResetConsumerGroupOffsets(ctx, cfg, request)
	if err != nil {
		return ConsumerOffsetResetPlan{}, err
	}
	identity.ClusterID, identity.ClusterName = stored.ID, stored.Name
	token, expires, err := s.previews.Issue(ctx, identity, request, preview)
	if err != nil {
		return ConsumerOffsetResetPlan{}, err
	}
	return grpcConsumerOffsetPlan(preview, token, expires), nil
}
func (s ConsumerGroupService) ApplyOffsetReset(ctx context.Context, input ApplyConsumerOffsetResetRequest) (DurableOperation, error) {
	_, stored, identity, err := s.authorize(ctx, input.Cluster, "consumer_group.offset_reset", input.GroupID)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil || s.previews == nil {
		return DurableOperation{}, fmt.Errorf("durable consumer group service is not configured")
	}
	if input.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, input.IdempotencyKey
	request, preview, err := s.previews.Verify(ctx, identity, input.PreviewToken)
	if err != nil || request.GroupID != input.GroupID {
		return DurableOperation{}, fmt.Errorf("invalid consumer offset preview")
	}
	if input.Confirmation != grpcConsumerOffsetConfirmation(preview) {
		return DurableOperation{}, fmt.Errorf("confirmation does not match preview")
	}
	record, created, operationErr := s.manager.SubmitConsumerOffsetReset(ctx, identity, request, preview)
	return durableOperationResult(record, created, operationErr)
}
func (s ConsumerGroupService) DeleteOffset(ctx context.Context, input DeleteConsumerOffsetRequest) (DurableOperation, error) {
	_, stored, identity, err := s.authorize(ctx, input.Cluster, "consumer_group.offset_reset", input.GroupID)
	if err != nil {
		return DurableOperation{}, err
	}
	expected := fmt.Sprintf("DELETE OFFSET %s %s:%d", input.GroupID, input.Topic, input.Partition)
	if input.Confirmation != expected || input.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("confirmation and idempotency key are required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, input.IdempotencyKey
	record, created, operationErr := s.manager.SubmitConsumerOffsetDelete(ctx, identity, kafka.DeleteConsumerGroupOffsetRequest{GroupID: input.GroupID, Topic: input.Topic, Partition: input.Partition})
	return durableOperationResult(record, created, operationErr)
}
func (s ConsumerGroupService) DeleteGroup(ctx context.Context, input DeleteConsumerGroupRequest) (DurableOperation, error) {
	_, stored, identity, err := s.authorize(ctx, input.Cluster, "consumer_group.delete", input.GroupID)
	if err != nil {
		return DurableOperation{}, err
	}
	if input.Confirmation != "DELETE GROUP "+input.GroupID || input.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("confirmation and idempotency key are required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, input.IdempotencyKey
	record, created, operationErr := s.manager.SubmitConsumerGroupDelete(ctx, identity, kafka.DeleteConsumerGroupRequest{GroupID: input.GroupID})
	return durableOperationResult(record, created, operationErr)
}
func (s ConsumerGroupService) RemoveStaticMembers(ctx context.Context, input RemoveConsumerMembersRequest) (DurableOperation, error) {
	_, stored, identity, err := s.authorize(ctx, input.Cluster, "consumer_group.remove_member", input.GroupID)
	if err != nil {
		return DurableOperation{}, err
	}
	ids := append([]string(nil), input.GroupInstanceIDs...)
	sort.Strings(ids)
	expected := fmt.Sprintf("REMOVE MEMBERS %s:%s", input.GroupID, strings.Join(ids, ","))
	if input.Confirmation != expected || input.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("confirmation and idempotency key are required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, input.IdempotencyKey
	record, created, operationErr := s.manager.SubmitConsumerRemoveMembers(ctx, identity, kafka.RemoveConsumerGroupMembersRequest{GroupID: input.GroupID, GroupInstanceIDs: ids})
	return durableOperationResult(record, created, operationErr)
}
func (s ConsumerGroupService) authorize(ctx context.Context, ref ClusterRef, capability, group string) (kafka.ClusterConfig, storage.Cluster, operations.RequestIdentity, error) {
	if s.authorizer == nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, fmt.Errorf("consumer group authorizer is not configured")
	}
	cfg, stored, err := s.clusters.resolveCluster(ctx, ref)
	if err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, err
	}
	if stored.ID == "" {
		stored = storage.Cluster{ID: cfg.ID, Name: cfg.Name, ReadOnly: cfg.ReadOnly, Enabled: true}
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, group)
	return cfg, stored, identity, err
}
func grpcConsumerOffsetPlan(preview kafka.ResetConsumerGroupOffsetsResult, token string, expires time.Time) ConsumerOffsetResetPlan {
	response := ConsumerOffsetResetPlan{GroupID: preview.GroupID, Mode: string(preview.Mode), PreviewToken: token, ExpiresAt: expires, Confirmation: grpcConsumerOffsetConfirmation(preview)}
	for _, item := range preview.Offsets {
		response.Offsets = append(response.Offsets, ConsumerOffsetReset{Topic: item.Topic, Partition: item.Partition, Current: item.Current, LogEnd: item.LogEnd, NewOffset: item.NewOffset, Timestamp: item.Timestamp})
	}
	return response
}
func grpcConsumerOffsetConfirmation(preview kafka.ResetConsumerGroupOffsetsResult) string {
	return fmt.Sprintf("RESET %s %d OFFSETS", preview.GroupID, len(preview.Offsets))
}
