package grpcapi

import (
	"context"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestACLServiceApplyCreateRequiresDurableIdempotency(t *testing.T) {
	manager := &grpcACLOperationManagerFake{}
	service := newAuthorizedACLService(&grpcACLOperatorFake{}, manager, nil)
	binding := ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"}
	if _, err := service.ApplyCreateACLs(context.Background(), ApplyCreateACLsRequest{Bindings: []ACLBinding{binding}}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	operation, err := service.ApplyCreateACLs(context.Background(), ApplyCreateACLsRequest{Bindings: []ACLBinding{binding}, IdempotencyKey: "acl-create-1"})
	if err != nil || operation.ID != "acl-operation" || manager.identity.IdempotencyKey != "acl-create-1" || manager.operation != operations.OperationACLCreate {
		t.Fatalf("operation=%#v manager=%#v err=%v", operation, manager, err)
	}
}

func TestACLServiceApplyDeleteRechecksSignedMatches(t *testing.T) {
	binding := kafka.ACLBinding{ResourceType: "Topic", ResourceName: "orders", PatternType: "Literal", Principal: "User:reader", Host: "*", Operation: "Read", PermissionType: "Allow"}
	operator := &grpcACLOperatorFake{deleteResult: kafka.DeleteACLResult{Operation: kafka.NewOperationResult("acl.delete", []kafka.TargetResult{{Status: kafka.OperationStatusPreviewed}}), Matches: []kafka.ACLBinding{binding}}}
	manager := &grpcACLOperationManagerFake{}
	codec := &grpcACLPreviewCodecFake{request: kafka.DeleteACLRequest{Binding: binding}, matches: []kafka.ACLBinding{binding}}
	service := newAuthorizedACLService(operator, manager, codec)
	operation, err := service.ApplyDeleteACL(context.Background(), ApplyDeleteACLRequest{PreviewToken: "signed", Confirmation: "DELETE 1 ACLS", IdempotencyKey: "acl-delete-1"})
	if err != nil || operation.ID != "acl-operation" || manager.operation != operations.OperationACLDelete || len(manager.matches) != 1 || !operator.lastDeleteRequest.ValidateOnly {
		t.Fatalf("operation=%#v manager=%#v request=%#v err=%v", operation, manager, operator.lastDeleteRequest, err)
	}
}

func newAuthorizedACLService(operator KafkaACLOperator, manager ACLOperationManager, codec ACLDeletePreviewCodec) ACLService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewACLService(ACLServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Manager: manager, Previews: codec,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcACLOperationManagerFake struct {
	identity  operations.RequestIdentity
	operation string
	matches   []kafka.ACLBinding
}

func (f *grpcACLOperationManagerFake) result(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.identity, f.operation = identity, operation
	return storage.OperationRecord{ID: "acl-operation", Operation: operation, Status: storage.OperationSucceeded}, kafka.OperationResult{}, true, nil
}
func (f *grpcACLOperationManagerFake) SubmitCreateACLs(_ context.Context, identity operations.RequestIdentity, _ kafka.CreateACLBatchRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationACLCreate)
}
func (f *grpcACLOperationManagerFake) SubmitDeleteACLs(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteACLRequest, matches []kafka.ACLBinding) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.matches = append([]kafka.ACLBinding(nil), matches...)
	return f.result(identity, operations.OperationACLDelete)
}

type grpcACLPreviewCodecFake struct {
	request kafka.DeleteACLRequest
	matches []kafka.ACLBinding
}

type grpcACLOperatorFake struct {
	deleteResult      kafka.DeleteACLResult
	lastDeleteRequest kafka.DeleteACLRequest
}

func (f *grpcACLOperatorFake) ListACLs(context.Context, kafka.ClusterConfig) ([]kafka.ACLBinding, error) {
	return nil, nil
}
func (f *grpcACLOperatorFake) CreateACLBatch(context.Context, kafka.ClusterConfig, kafka.CreateACLBatchRequest) (kafka.OperationResult, error) {
	return kafka.OperationResult{}, nil
}
func (f *grpcACLOperatorFake) DeleteACL(_ context.Context, _ kafka.ClusterConfig, request kafka.DeleteACLRequest) (kafka.DeleteACLResult, error) {
	f.lastDeleteRequest = request
	return f.deleteResult, nil
}

func (f *grpcACLPreviewCodecFake) Issue(context.Context, kafka.ClusterConfig, kafka.DeleteACLRequest, kafka.DeleteACLResult) (string, time.Time, error) {
	return "signed", time.Now().Add(time.Minute), nil
}
func (f *grpcACLPreviewCodecFake) Verify(context.Context, kafka.ClusterConfig, string, string) (kafka.DeleteACLRequest, []kafka.ACLBinding, error) {
	return f.request, append([]kafka.ACLBinding(nil), f.matches...), nil
}
