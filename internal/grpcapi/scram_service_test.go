package grpcapi

import (
	"context"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestSCRAMServiceUpsertUsesWriteOnlyDurableRequest(t *testing.T) {
	manager := &grpcSCRAMOperationManagerFake{}
	service := newAuthorizedSCRAMService(manager)
	if _, err := service.UpsertSCRAMCredential(context.Background(), UpsertSCRAMCredentialRequest{User: "app", Mechanism: "SCRAM-SHA-512", Iterations: 4096, Password: []byte{1}}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	operation, err := service.UpsertSCRAMCredential(context.Background(), UpsertSCRAMCredentialRequest{User: "app", Mechanism: "SCRAM-SHA-512", Iterations: 4096, Password: []byte{1}, IdempotencyKey: "scram-upsert-1"})
	if err != nil || operation.ID != "scram-operation" || !manager.passwordPresent || manager.identity.IdempotencyKey != "scram-upsert-1" {
		t.Fatalf("operation=%#v manager=%#v err=%v", operation, manager, err)
	}
}

func TestSCRAMServiceDeleteRequiresExactConfirmation(t *testing.T) {
	manager := &grpcSCRAMOperationManagerFake{}
	service := newAuthorizedSCRAMService(manager)
	if _, err := service.DeleteSCRAMCredential(context.Background(), DeleteSCRAMCredentialRequest{User: "app", Mechanism: "SCRAM-SHA-512", Confirmation: "wrong", IdempotencyKey: "scram-delete-1"}); err == nil {
		t.Fatal("wrong confirmation accepted")
	}
	operation, err := service.DeleteSCRAMCredential(context.Background(), DeleteSCRAMCredentialRequest{User: "app", Mechanism: "SCRAM-SHA-512", Confirmation: "app:SCRAM-SHA-512", IdempotencyKey: "scram-delete-1"})
	if err != nil || operation.ID != "scram-operation" || manager.operation != operations.OperationSCRAMDelete {
		t.Fatalf("operation=%#v manager=%#v err=%v", operation, manager, err)
	}
}

func newAuthorizedSCRAMService(manager SCRAMOperationManager) SCRAMService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewSCRAMService(SCRAMServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    &governanceListOperator{}, Manager: manager,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcSCRAMOperationManagerFake struct {
	identity        operations.RequestIdentity
	operation       string
	passwordPresent bool
}

func (f *grpcSCRAMOperationManagerFake) result(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.identity, f.operation = identity, operation
	return storage.OperationRecord{ID: "scram-operation", Operation: operation, Status: storage.OperationSucceeded}, kafka.OperationResult{}, true, nil
}
func (f *grpcSCRAMOperationManagerFake) SubmitUpsertSCRAM(_ context.Context, identity operations.RequestIdentity, request kafka.UpsertSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.passwordPresent = len(request.Password) > 0
	return f.result(identity, operations.OperationSCRAMUpsert)
}
func (f *grpcSCRAMOperationManagerFake) SubmitDeleteSCRAM(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteSCRAMCredentialRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationSCRAMDelete)
}
