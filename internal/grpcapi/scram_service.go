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

type SCRAMService struct {
	clusters   ClusterService
	kafka      KafkaSCRAMOperator
	manager    SCRAMOperationManager
	authorizer KafkaMutationAuthorizer
}
type SCRAMServiceOptions struct {
	Clusters   ClusterService
	Kafka      KafkaSCRAMOperator
	Manager    SCRAMOperationManager
	Authorizer KafkaMutationAuthorizer
}

func NewSCRAMService(options SCRAMServiceOptions) SCRAMService {
	return SCRAMService{clusters: options.Clusters, kafka: options.Kafka, manager: options.Manager, authorizer: options.Authorizer}
}

func (s SCRAMService) ListSCRAMCredentials(ctx context.Context, request ListSCRAMCredentialsRequest) (ListSCRAMCredentialsResponse, error) {
	cluster, err := s.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListSCRAMCredentialsResponse{}, err
	}
	credentials, err := s.kafka.ListSCRAMCredentials(ctx, cluster)
	if err != nil {
		return ListSCRAMCredentialsResponse{}, fmt.Errorf("list SCRAM credentials: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.SCRAMCredential, 0, len(credentials))
	for _, credential := range credentials {
		if filter == "" || strings.Contains(strings.ToLower(credential.User+"\x00"+credential.Mechanism+"\x00"+credential.ErrorMessage), filter) {
			filtered = append(filtered, credential)
		}
	}
	field, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"user": {}, "mechanism": {}, "iterations": {}}, "user")
	if err != nil {
		return ListSCRAMCredentialsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch field {
		case "mechanism":
			comparison = strings.Compare(filtered[i].Mechanism, filtered[j].Mechanism)
		case "iterations":
			comparison = int(filtered[i].Iterations - filtered[j].Iterations)
		default:
			comparison = strings.Compare(filtered[i].User, filtered[j].User)
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListSCRAMCredentialsResponse{}, err
	}
	response := ListSCRAMCredentialsResponse{Credentials: make([]SCRAMCredential, 0, end-start), Page: page}
	for _, credential := range filtered[start:end] {
		response.Credentials = append(response.Credentials, SCRAMCredential{User: credential.User, Mechanism: credential.Mechanism, Iterations: credential.Iterations, ErrorMessage: credential.ErrorMessage})
	}
	return response, nil
}

func (s SCRAMService) UpsertSCRAMCredential(ctx context.Context, request UpsertSCRAMCredentialRequest) (DurableOperation, error) {
	stored, identity, err := s.authorizeMutation(ctx, request.Cluster, "scram.update")
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable SCRAM manager and idempotency key are required")
	}
	password := append([]byte(nil), request.Password...)
	defer clear(password)
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitUpsertSCRAM(ctx, identity, kafka.UpsertSCRAMCredentialRequest{User: request.User, Mechanism: request.Mechanism, Iterations: request.Iterations, Password: password})
	return durableOperationResult(record, created, operationErr)
}

func (s SCRAMService) DeleteSCRAMCredential(ctx context.Context, request DeleteSCRAMCredentialRequest) (DurableOperation, error) {
	expected := strings.TrimSpace(request.User) + ":" + strings.TrimSpace(request.Mechanism)
	if request.Confirmation != expected {
		return DurableOperation{}, fmt.Errorf("confirmation must exactly match user:mechanism")
	}
	stored, identity, err := s.authorizeMutation(ctx, request.Cluster, "scram.delete")
	if err != nil {
		return DurableOperation{}, err
	}
	if s.manager == nil || strings.TrimSpace(request.IdempotencyKey) == "" {
		return DurableOperation{}, fmt.Errorf("durable SCRAM manager and idempotency key are required")
	}
	identity.ClusterID, identity.ClusterName, identity.IdempotencyKey = stored.ID, stored.Name, request.IdempotencyKey
	record, _, created, operationErr := s.manager.SubmitDeleteSCRAM(ctx, identity, kafka.DeleteSCRAMCredentialRequest{User: request.User, Mechanism: request.Mechanism})
	return durableOperationResult(record, created, operationErr)
}

func (s SCRAMService) authorizeMutation(ctx context.Context, ref ClusterRef, capability string) (storage.Cluster, operations.RequestIdentity, error) {
	if s.authorizer == nil {
		return storage.Cluster{}, operations.RequestIdentity{}, fmt.Errorf("SCRAM mutation authorizer is not configured")
	}
	_, stored, err := s.clusters.resolveCluster(ctx, ref)
	if err != nil {
		return storage.Cluster{}, operations.RequestIdentity{}, err
	}
	identity, err := s.authorizer.AuthorizeKafkaMutation(ctx, stored, capability, "")
	return stored, identity, err
}

func (s SCRAMService) resolveCluster(ctx context.Context, ref ClusterRef) (kafka.ClusterConfig, error) {
	if s.kafka == nil {
		return kafka.ClusterConfig{}, fmt.Errorf("Kafka SCRAM operator is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, ref)
	return cluster, err
}
