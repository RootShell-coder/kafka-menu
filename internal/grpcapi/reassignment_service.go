package grpcapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type ReassignmentService struct {
	clusters   ClusterService
	kafka      KafkaReassignmentOperator
	manager    ReassignmentOperationManager
	operations DurableOperationStore
	authorizer KafkaMutationAuthorizer
	previews   ReassignmentPreviewCodec
}

type ReassignmentServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaReassignmentOperator
	Manager    ReassignmentOperationManager
	Operations DurableOperationStore
	Authorizer KafkaMutationAuthorizer
	Previews   ReassignmentPreviewCodec
}

func NewReassignmentService(options ReassignmentServiceOptions) ReassignmentService {
	return ReassignmentService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, operations: options.Operations, authorizer: options.Authorizer, previews: options.Previews}
}

func (s ReassignmentService) PreviewReassignment(ctx context.Context, request PreviewReassignmentRequest) (ReassignmentPlan, error) {
	cluster, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "topic.manage_partitions", request.Topic)
	if err != nil {
		return ReassignmentPlan{}, err
	}
	if s.kafka == nil || s.previews == nil {
		return ReassignmentPlan{}, fmt.Errorf("reassignment preview service is not configured")
	}
	changes := make([]kafka.PartitionReassignmentChange, 0, len(request.Changes))
	for _, change := range request.Changes {
		changes = append(changes, kafka.PartitionReassignmentChange{Partition: change.Partition, TargetReplicas: append([]int32(nil), change.TargetReplicas...)})
	}
	plan, err := s.kafka.PlanPartitionReassignment(ctx, cluster, kafka.PartitionReassignmentRequest{Topic: strings.TrimSpace(request.Topic), Changes: changes})
	if err != nil {
		return ReassignmentPlan{}, err
	}
	identity.ClusterID, identity.ClusterName = stored.ID, stored.Name
	token, expiresAt, err := s.previews.Issue(ctx, identity, plan)
	if err != nil {
		return ReassignmentPlan{}, err
	}
	return reassignmentPlanFromKafka(plan, token, expiresAt), nil
}

func (s ReassignmentService) ListReassignments(ctx context.Context, request ListReassignmentsRequest) (ListReassignmentsResponse, error) {
	cluster, _, _, err := s.resolveAuthorized(ctx, request.Cluster, "topic.view", "")
	if err != nil {
		return ListReassignmentsResponse{}, err
	}
	if s.kafka == nil {
		return ListReassignmentsResponse{}, fmt.Errorf("Kafka reassignment service is not configured")
	}
	items, err := s.kafka.ListPartitionReassignments(ctx, cluster)
	if err != nil {
		return ListReassignmentsResponse{}, fmt.Errorf("list partition reassignments: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.PartitionReassignment, 0, len(items))
	for _, item := range items {
		if filter == "" || strings.Contains(strings.ToLower(item.Topic), filter) {
			filtered = append(filtered, item)
		}
	}
	field, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"topic": {}, "partition": {}}, "topic")
	if err != nil {
		return ListReassignmentsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		if field == "partition" {
			comparison = int(filtered[i].Partition - filtered[j].Partition)
		} else {
			comparison = strings.Compare(filtered[i].Topic, filtered[j].Topic)
			if comparison == 0 {
				comparison = int(filtered[i].Partition - filtered[j].Partition)
			}
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListReassignmentsResponse{}, err
	}
	response := ListReassignmentsResponse{Reassignments: make([]PartitionReassignment, 0, end-start), Page: page}
	for _, item := range filtered[start:end] {
		response.Reassignments = append(response.Reassignments, PartitionReassignment{Topic: item.Topic, Partition: item.Partition, Replicas: item.Replicas, AddingReplicas: item.AddingReplicas, RemovingReplicas: item.RemovingReplicas, ProgressAvailable: item.ProgressAvailable, ProgressPercent: item.ProgressPercent, CopiedBytes: item.CopiedBytes, EstimatedBytes: item.EstimatedBytes, ProgressUpdatedAt: item.ProgressUpdatedAt})
	}
	return response, nil
}

func (s ReassignmentService) StartReassignment(ctx context.Context, request StartReassignmentRequest) (DurableOperation, error) {
	if strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	_, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "topic.manage_partitions", request.ConfirmTopic)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil || s.previews == nil {
		return DurableOperation{}, fmt.Errorf("durable reassignment service is not configured")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	plan, err := s.previews.Verify(ctx, identity, request.PreviewToken)
	if err != nil {
		return DurableOperation{}, err
	}
	if request.ConfirmTopic != plan.Topic {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match previewed topic")
	}
	record, created, operationErr := s.manager.SubmitAlter(ctx, identity, plan)
	return durableOperationResult(record, created, operationErr)
}

func (s ReassignmentService) CancelReassignment(ctx context.Context, request CancelReassignmentRequest) (DurableOperation, error) {
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	if request.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	expected := fmt.Sprintf("CANCEL %s:%s", request.Topic, joinPartitions(request.Partitions))
	if request.Confirmation != expected {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match %s", expected)
	}
	_, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "topic.manage_partitions", request.Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil {
		return DurableOperation{}, fmt.Errorf("durable reassignment service is not configured")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, created, operationErr := s.manager.SubmitCancel(ctx, identity, kafka.CancelPartitionReassignmentsRequest{Topic: request.Topic, Partitions: request.Partitions})
	return durableOperationResult(record, created, operationErr)
}

func (s ReassignmentService) ElectPreferredLeaders(ctx context.Context, request ElectPreferredLeadersRequest) (DurableOperation, error) {
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	if request.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	expected := fmt.Sprintf("ELECT %s:%s", request.Topic, joinPartitions(request.Partitions))
	if request.Confirmation != expected {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match %s", expected)
	}
	_, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "broker.elect_leader", request.Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil {
		return DurableOperation{}, fmt.Errorf("durable Kafka operation service is not configured")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, created, operationErr := s.manager.SubmitPreferredLeaders(ctx, identity, kafka.ElectPreferredLeadersRequest{Topic: request.Topic, Partitions: request.Partitions})
	return durableOperationResult(record, created, operationErr)
}

func (s ReassignmentService) ElectUncleanLeaders(ctx context.Context, request ElectUncleanLeadersRequest) (DurableOperation, error) {
	request.Topic = strings.TrimSpace(request.Topic)
	sort.Slice(request.Partitions, func(i, j int) bool { return request.Partitions[i] < request.Partitions[j] })
	if request.IdempotencyKey == "" {
		return DurableOperation{}, fmt.Errorf("idempotency key is required")
	}
	expected := fmt.Sprintf("I ACCEPT DATA LOSS UNCLEAN ELECT %s:%s", request.Topic, joinPartitions(request.Partitions))
	if request.Confirmation != expected {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match %s", expected)
	}
	_, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "broker.elect_unclean_leader", request.Topic)
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil {
		return DurableOperation{}, fmt.Errorf("durable Kafka operation service is not configured")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, created, operationErr := s.manager.SubmitUncleanLeaders(ctx, identity, kafka.ElectUncleanLeadersRequest{Topic: request.Topic, Partitions: request.Partitions})
	return durableOperationResult(record, created, operationErr)
}

func (s ReassignmentService) ListOperations(ctx context.Context, request ListOperationsRequest) (ListOperationsResponse, error) {
	_, stored, identity, err := s.resolveAuthorized(ctx, request.Cluster, "cluster.view", "")
	if err != nil {
		return ListOperationsResponse{}, err
	}
	if s.operations == nil {
		return ListOperationsResponse{}, fmt.Errorf("durable operation store is not configured")
	}
	descending := true
	if value := strings.ToLower(strings.TrimSpace(request.Page.Sort)); value != "" {
		if value == "updated asc" {
			descending = false
		} else if value != "updated" && value != "updated desc" {
			return ListOperationsResponse{}, fmt.Errorf("operations sort must be updated asc or updated desc")
		}
	}
	listRequest := storage.OperationListRequest{ClusterID: stored.ID, PrincipalSource: identity.PrincipalSource, PrincipalID: identity.PrincipalID, Filter: request.Page.Filter, Limit: pageSize(request.Page, 100, 500), Descending: descending}
	if request.Page.PageToken != "" {
		cursor, decodeErr := decodeGRPCOperationCursor(request.Page.PageToken)
		if decodeErr != nil || cursor.Descending != descending {
			return ListOperationsResponse{}, fmt.Errorf("invalid operations page token")
		}
		listRequest.CursorUpdatedAt, listRequest.CursorID = cursor.UpdatedAt, cursor.ID
	}
	page, err := s.operations.ListOperationsPage(ctx, listRequest)
	if err != nil {
		return ListOperationsResponse{}, err
	}
	response := ListOperationsResponse{Operations: make([]DurableOperation, 0, len(page.Operations)), Page: PageResponse{TotalSize: int64(page.Total)}}
	for _, record := range page.Operations {
		response.Operations = append(response.Operations, durableOperationFromStorage(record, false))
	}
	if page.Next != nil {
		response.Page.NextPageToken = encodeGRPCOperationCursor(*page.Next, descending)
	}
	return response, nil
}

type grpcOperationCursor struct {
	UpdatedAt  time.Time `json:"updated_at"`
	ID         string    `json:"id"`
	Descending bool      `json:"descending"`
}

func encodeGRPCOperationCursor(record storage.OperationRecord, descending bool) string {
	payload, _ := json.Marshal(grpcOperationCursor{UpdatedAt: record.UpdatedAt, ID: record.ID, Descending: descending})
	return base64.RawURLEncoding.EncodeToString(payload)
}
func decodeGRPCOperationCursor(token string) (grpcOperationCursor, error) {
	payload, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return grpcOperationCursor{}, err
	}
	var cursor grpcOperationCursor
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return cursor, err
	}
	if cursor.UpdatedAt.IsZero() || strings.TrimSpace(cursor.ID) == "" {
		return cursor, fmt.Errorf("incomplete cursor")
	}
	return cursor, nil
}

func (s ReassignmentService) resolveAuthorized(ctx context.Context, ref ClusterRef, capability, topic string) (kafka.ClusterConfig, storage.Cluster, operations.RequestIdentity, error) {
	if s.authorizer == nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, fmt.Errorf("reassignment authorizer is not configured")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, ref)
	if err != nil {
		return kafka.ClusterConfig{}, storage.Cluster{}, operations.RequestIdentity{}, err
	}
	if stored.ID == "" {
		stored = storage.Cluster{ID: cluster.ID, Name: cluster.Name, ReadOnly: cluster.ReadOnly, Enabled: true}
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, topic)
	return cluster, stored, identity, err
}

func reassignmentPlanFromKafka(plan kafka.PartitionReassignmentPlan, token string, expiresAt time.Time) ReassignmentPlan {
	response := ReassignmentPlan{Topic: plan.Topic, PreviewToken: token, ExpiresAt: expiresAt, Changes: make([]ReassignmentPlanChange, 0, len(plan.Changes))}
	for _, item := range plan.Changes {
		response.Changes = append(response.Changes, ReassignmentPlanChange{Partition: item.Partition, CurrentReplicas: item.CurrentReplicas, TargetReplicas: item.TargetReplicas, AddingReplicas: item.AddingReplicas, RemovingReplicas: item.RemovingReplicas})
	}
	return response
}

func durableOperationFromStorage(record storage.OperationRecord, created bool) DurableOperation {
	return DurableOperation{ID: record.ID, Operation: record.Operation, Status: string(record.Status), ClusterID: record.ClusterID, ClusterName: record.ClusterName, PrincipalSource: record.PrincipalSource, PrincipalID: record.PrincipalID, TargetJSON: record.TargetJSON, ResultJSON: record.ResultJSON, ErrorMessage: record.ErrorMessage, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt, Created: created}
}

func durableOperationResult(record storage.OperationRecord, created bool, operationErr error) (DurableOperation, error) {
	response := durableOperationFromStorage(record, created)
	if operationErr == nil {
		return response, nil
	}
	if record.ID == "" {
		return response, operationErr
	}
	if details, ok := kafka.ErrorDetails(operationErr); ok && details.Code == kafka.ErrorCodeConflict && !created {
		return response, operationErr
	}
	return response, nil
}

func joinPartitions(values []int32) string {
	parts := make([]string, len(values))
	for i, value := range values {
		parts[i] = fmt.Sprint(value)
	}
	return strings.Join(parts, ",")
}
