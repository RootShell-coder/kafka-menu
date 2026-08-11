package grpcapi

import (
	"context"
	"errors"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestBrokerServicePreviewConfigsIsAuthorizedValidateOnly(t *testing.T) {
	operator := &fakeKafkaReader{alterBrokerConfigResult: kafka.NewOperationResult("broker.alter_config", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "broker_config", Name: "broker:1"}, Status: kafka.OperationStatusPreviewed}})}
	service := newAuthorizedBrokerService(operator, nil)
	result, err := service.PreviewAlterBrokerConfigs(context.Background(), PreviewAlterBrokerConfigsRequest{BrokerIDs: []int32{1}, Set: map[string]string{"num.io.threads": "8"}})
	if err != nil {
		t.Fatalf("preview broker configs: %v", err)
	}
	if result.Status != "previewed" || len(result.Targets) != 1 || !operator.lastAlterBrokerConfigRequest.ValidateOnly {
		t.Fatalf("unexpected result=%#v request=%#v", result, operator.lastAlterBrokerConfigRequest)
	}
}

func TestBrokerServiceApplyConfigsRequiresIdempotencyAndDurableManager(t *testing.T) {
	manager := &grpcBrokerOperationManagerFake{}
	service := newAuthorizedBrokerService(&fakeKafkaReader{}, manager)
	if _, err := service.ApplyAlterBrokerConfigs(context.Background(), ApplyAlterBrokerConfigsRequest{BrokerIDs: []int32{1}}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	operation, err := service.ApplyAlterBrokerConfigs(context.Background(), ApplyAlterBrokerConfigsRequest{BrokerIDs: []int32{1}, Set: map[string]string{"num.io.threads": "8"}, IdempotencyKey: "broker-config-1"})
	if err != nil || operation.ID != "broker-config-operation" || manager.identity.IdempotencyKey != "broker-config-1" || manager.request.ValidateOnly {
		t.Fatalf("operation=%#v identity=%#v request=%#v err=%v", operation, manager.identity, manager.request, err)
	}
}

func TestBrokerServiceApplyReturnsDurablePartialButPreservesIdempotencyConflict(t *testing.T) {
	partialManager := &grpcBrokerOperationManagerFake{
		record:  storage.OperationRecord{ID: "partial-operation", Operation: operations.OperationBrokerConfig, Status: storage.OperationPartial, ResultJSON: `{"status":"partial","targets":[{"status":"succeeded"},{"status":"failed"}]}`, ErrorMessage: "partial"},
		result:  kafka.NewOperationResult(operations.OperationBrokerConfig, []kafka.TargetResult{{Status: kafka.OperationStatusSucceeded}, {Status: kafka.OperationStatusFailed}}),
		created: true,
		err:     &kafka.OperationError{Code: kafka.ErrorCodePartial, Operation: operations.OperationBrokerConfig, Err: errors.New("one target failed")},
	}
	service := newAuthorizedBrokerService(&fakeKafkaReader{}, partialManager)
	operation, err := service.ApplyAlterBrokerConfigs(context.Background(), ApplyAlterBrokerConfigsRequest{BrokerIDs: []int32{1, 2}, Set: map[string]string{"num.io.threads": "8"}, IdempotencyKey: "partial-key"})
	if err != nil || operation.ID != "partial-operation" || operation.Status != string(storage.OperationPartial) || operation.ErrorMessage != "partial" {
		t.Fatalf("partial operation=%#v err=%v", operation, err)
	}

	conflictManager := &grpcBrokerOperationManagerFake{
		record:  storage.OperationRecord{ID: "existing-operation", Operation: operations.OperationBrokerConfig, Status: storage.OperationSucceeded},
		created: false,
		err:     &kafka.OperationError{Code: kafka.ErrorCodeConflict, Operation: operations.OperationBrokerConfig, Err: errors.New("idempotency key conflict")},
	}
	service = newAuthorizedBrokerService(&fakeKafkaReader{}, conflictManager)
	if _, err := service.ApplyAlterBrokerConfigs(context.Background(), ApplyAlterBrokerConfigsRequest{BrokerIDs: []int32{1}, Set: map[string]string{"num.io.threads": "9"}, IdempotencyKey: "conflict-key"}); err == nil {
		t.Fatal("idempotency conflict was converted to a successful durable response")
	}
}

func newAuthorizedBrokerService(operator KafkaBrokerOperator, manager BrokerOperationManager) BrokerService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewBrokerService(BrokerServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Manager: manager,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcBrokerOperationManagerFake struct {
	identity operations.RequestIdentity
	request  kafka.AlterBrokerConfigsRequest
	record   storage.OperationRecord
	result   kafka.OperationResult
	created  bool
	err      error
}

func (f *grpcBrokerOperationManagerFake) SubmitBrokerConfigs(_ context.Context, identity operations.RequestIdentity, request kafka.AlterBrokerConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.identity, f.request = identity, request
	if f.record.ID != "" || f.err != nil {
		return f.record, f.result, f.created, f.err
	}
	return storage.OperationRecord{ID: "broker-config-operation", Operation: operations.OperationBrokerConfig, Status: storage.OperationSucceeded}, kafka.OperationResult{}, true, nil
}
