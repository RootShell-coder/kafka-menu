package grpcapi

import (
	"context"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestQuotaServicePreviewMapsTypedCompositeEntity(t *testing.T) {
	operator := &fakeKafkaReader{quotaOperationResult: kafka.NewOperationResult("quota.alter", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "client_quota", Name: "client-id=producer,user=<default>"}, Status: kafka.OperationStatusPreviewed}})}
	service := newAuthorizedQuotaService(operator, nil)
	result, err := service.PreviewAlterClientQuota(context.Background(), PreviewAlterClientQuotaRequest{Entity: []ClientQuotaEntityComponent{{Type: "user", Match: "default"}, {Type: "client-id", Match: "exact", Name: "producer"}}, ConfigKey: "producer_byte_rate", Value: 1024})
	if err != nil || result.Status != "previewed" || len(operator.lastAlterQuotaRequest.Entity) != 2 || !operator.lastAlterQuotaRequest.ValidateOnly {
		t.Fatalf("result=%#v request=%#v error=%v", result, operator.lastAlterQuotaRequest, err)
	}
}

func TestQuotaServiceApplyRequiresDurableIdempotency(t *testing.T) {
	manager := &grpcQuotaOperationManagerFake{}
	service := newAuthorizedQuotaService(&fakeKafkaReader{}, manager)
	request := PreviewAlterClientQuotaRequest{Entity: []ClientQuotaEntityComponent{{Type: "user", Match: "default"}}, ConfigKey: "producer_byte_rate", Value: 1024}
	if _, err := service.ApplyAlterClientQuota(context.Background(), ApplyAlterClientQuotaRequest{PreviewAlterClientQuotaRequest: request}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	operation, err := service.ApplyAlterClientQuota(context.Background(), ApplyAlterClientQuotaRequest{PreviewAlterClientQuotaRequest: request, IdempotencyKey: "quota-alter-1"})
	if err != nil || operation.ID != "quota-operation" || manager.identity.IdempotencyKey != "quota-alter-1" || manager.request.ValidateOnly {
		t.Fatalf("operation=%#v manager=%#v err=%v", operation, manager, err)
	}
}

func newAuthorizedQuotaService(operator KafkaQuotaOperator, manager QuotaOperationManager) QuotaService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewQuotaService(QuotaServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Manager: manager,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcQuotaOperationManagerFake struct {
	identity operations.RequestIdentity
	request  kafka.AlterClientQuotaRequest
}

func (f *grpcQuotaOperationManagerFake) SubmitAlterClientQuota(_ context.Context, identity operations.RequestIdentity, request kafka.AlterClientQuotaRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.identity, f.request = identity, request
	return storage.OperationRecord{ID: "quota-operation", Operation: operations.OperationQuotaAlter, Status: storage.OperationSucceeded}, kafka.OperationResult{}, true, nil
}
