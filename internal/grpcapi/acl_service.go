package grpcapi

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type ACLService struct {
	clusters   ClusterService
	kafka      KafkaACLOperator
	previews   ACLDeletePreviewCodec
	manager    ACLOperationManager
	authorizer KafkaMutationAuthorizer
}

type ACLServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaACLOperator
	Previews   ACLDeletePreviewCodec
	Manager    ACLOperationManager
	Authorizer KafkaMutationAuthorizer
}

func NewACLService(options ACLServiceOptions) ACLService {
	return ACLService{clusters: options.Clusters, kafka: options.Kafka, previews: options.Previews, manager: options.Manager, authorizer: options.Authorizer}
}

func (s ACLService) ListACLs(ctx context.Context, request ListACLsRequest) (ListACLsResponse, error) {
	cluster, err := s.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListACLsResponse{}, err
	}
	bindings, err := s.kafka.ListACLs(ctx, cluster)
	if err != nil {
		return ListACLsResponse{}, fmt.Errorf("list ACLs: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.ACLBinding, 0, len(bindings))
	for _, binding := range bindings {
		if filter == "" || strings.Contains(strings.ToLower(strings.Join([]string{binding.ResourceType, binding.ResourceName, binding.PatternType, binding.Principal, binding.Host, binding.Operation, binding.PermissionType}, "\x00")), filter) {
			filtered = append(filtered, binding)
		}
	}
	field, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"resource": {}, "principal": {}, "operation": {}, "permission": {}}, "resource")
	if err != nil {
		return ListACLsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch field {
		case "principal":
			comparison = strings.Compare(filtered[i].Principal, filtered[j].Principal)
		case "operation":
			comparison = strings.Compare(filtered[i].Operation, filtered[j].Operation)
		case "permission":
			comparison = strings.Compare(filtered[i].PermissionType, filtered[j].PermissionType)
		default:
			comparison = strings.Compare(filtered[i].ResourceType+"\x00"+filtered[i].ResourceName, filtered[j].ResourceType+"\x00"+filtered[j].ResourceName)
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListACLsResponse{}, err
	}
	response := ListACLsResponse{ACLs: make([]ACLBinding, 0, end-start), Page: page}
	for _, binding := range filtered[start:end] {
		response.ACLs = append(response.ACLs, grpcACLBinding(binding))
	}
	return response, nil
}

func grpcACLBinding(binding kafka.ACLBinding) ACLBinding {
	return ACLBinding{ResourceType: binding.ResourceType, ResourceName: binding.ResourceName, PatternType: binding.PatternType, Principal: binding.Principal, Host: binding.Host, Operation: binding.Operation, PermissionType: binding.PermissionType}
}

func (s ACLService) ApplyCreateACLs(ctx context.Context, request ApplyCreateACLsRequest) (DurableOperation, error) {
	if s.manager == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable ACL manager and idempotency key are required")
	}
	bindings := make([]kafka.ACLBinding, 0, len(request.Bindings))
	for _, binding := range request.Bindings {
		bindings = append(bindings, kafkaACLBinding(binding))
	}
	stored, identity, err := s.authorizeBindings(ctx, request.Cluster, bindings, "acl.create")
	if err != nil {
		return DurableOperation{}, err
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitCreateACLs(ctx, identity, kafka.CreateACLBatchRequest{Bindings: bindings})
	return durableOperationResult(record, created, operationErr)
}

func (s ACLService) PreviewDeleteACL(ctx context.Context, request PreviewDeleteACLRequest) (DeleteACLResponse, error) {
	if s.previews == nil {
		return DeleteACLResponse{}, fmt.Errorf("ACL delete preview codec is not configured")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DeleteACLResponse{}, err
	}
	coreRequest := kafka.DeleteACLRequest{Binding: kafkaACLBinding(request.Binding), ValidateOnly: true}
	if _, err := s.authorizeBindingsForCluster(ctx, stored, []kafka.ACLBinding{coreRequest.Binding}, "acl.delete"); err != nil {
		return DeleteACLResponse{}, err
	}
	result, operationErr := s.kafka.DeleteACL(ctx, cluster, coreRequest)
	response := deleteACLResponseFromKafka(result)
	if operationErr != nil || len(result.Matches) == 0 {
		return response, operationErr
	}
	response.PreviewToken, response.ExpiresAt, err = s.previews.Issue(ctx, cluster, coreRequest, result)
	return response, err
}

func (s ACLService) ApplyDeleteACL(ctx context.Context, request ApplyDeleteACLRequest) (DurableOperation, error) {
	if s.previews == nil || s.manager == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("ACL preview codec, durable manager and idempotency key are required")
	}
	cluster, stored, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return DurableOperation{}, err
	}
	coreRequest, expected, err := s.previews.Verify(ctx, cluster, request.PreviewToken, request.Confirmation)
	if err != nil {
		return DurableOperation{}, err
	}
	identity, err := s.authorizeBindingsForCluster(ctx, stored, []kafka.ACLBinding{coreRequest.Binding}, "acl.delete")
	if err != nil {
		return DurableOperation{}, err
	}
	currentRequest := coreRequest
	currentRequest.ValidateOnly = true
	current, err := s.kafka.DeleteACL(ctx, cluster, currentRequest)
	if err != nil {
		return DurableOperation{}, err
	}
	if !reflect.DeepEqual(canonicalGRPCACLs(current.Matches), canonicalGRPCACLs(expected)) {
		return DurableOperation{}, fmt.Errorf("ACL delete preview is stale")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitDeleteACLs(ctx, identity, coreRequest, current.Matches)
	return durableOperationResult(record, created, operationErr)
}

func (s ACLService) authorizeBindings(ctx context.Context, ref ClusterRef, bindings []kafka.ACLBinding, capability string) (storage.Cluster, operations.RequestIdentity, error) {
	_, stored, err := s.clusters.resolveCluster(ctx, ref)
	if err != nil {
		return storage.Cluster{}, operations.RequestIdentity{}, err
	}
	identity, err := s.authorizeBindingsForCluster(ctx, stored, bindings, capability)
	return stored, identity, err
}

func (s ACLService) authorizeBindingsForCluster(ctx context.Context, stored storage.Cluster, bindings []kafka.ACLBinding, capability string) (operations.RequestIdentity, error) {
	if s.authorizer == nil {
		return operations.RequestIdentity{}, fmt.Errorf("ACL mutation authorizer is not configured")
	}
	var identity operations.RequestIdentity
	for _, binding := range bindings {
		topic := ""
		if strings.EqualFold(binding.ResourceType, "topic") {
			topic = binding.ResourceName
		}
		current, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, topic)
		if err != nil {
			return operations.RequestIdentity{}, err
		}
		identity = current
	}
	return identity, nil
}

func canonicalGRPCACLs(bindings []kafka.ACLBinding) []kafka.ACLBinding {
	result := append([]kafka.ACLBinding(nil), bindings...)
	sort.Slice(result, func(i, j int) bool { return fmt.Sprint(result[i]) < fmt.Sprint(result[j]) })
	return result
}

func (s ACLService) resolveCluster(ctx context.Context, ref ClusterRef) (kafka.ClusterConfig, error) {
	if s.kafka == nil {
		return kafka.ClusterConfig{}, fmt.Errorf("Kafka ACL operator is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, ref)
	return cluster, err
}

func kafkaACLBinding(binding ACLBinding) kafka.ACLBinding {
	return kafka.ACLBinding{ResourceType: binding.ResourceType, ResourceName: binding.ResourceName, PatternType: binding.PatternType, Principal: binding.Principal, Host: binding.Host, Operation: binding.Operation, PermissionType: binding.PermissionType}
}

func deleteACLResponseFromKafka(result kafka.DeleteACLResult) DeleteACLResponse {
	response := DeleteACLResponse{Result: operationResultFromKafka(result.Operation), Deleted: int32(result.Deleted), Matches: make([]ACLBinding, 0, len(result.Matches))}
	for _, match := range result.Matches {
		response.Matches = append(response.Matches, ACLBinding{ResourceType: match.ResourceType, ResourceName: match.ResourceName, PatternType: match.PatternType, Principal: match.Principal, Host: match.Host, Operation: match.Operation, PermissionType: match.PermissionType})
	}
	return response
}
