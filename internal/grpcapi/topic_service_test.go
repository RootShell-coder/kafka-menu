package grpcapi

import (
	"context"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestTopicServicePreviewUsesValidateOnly(t *testing.T) {
	operator := &fakeKafkaReader{topicOperationResult: kafka.NewOperationResult("topic.operation", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic", Name: "orders"}, Status: kafka.OperationStatusPreviewed}})}
	service := newAuthorizedTopicService(operator, nil)
	if result, err := service.PreviewCreateTopic(context.Background(), PreviewCreateTopicRequest{Name: "orders", Partitions: 3, ReplicationFactor: 2, Configs: map[string]string{"cleanup.policy": "compact"}}); err != nil || result.Status != "previewed" || !operator.lastCreateTopicRequest.ValidateOnly {
		t.Fatalf("create result=%#v request=%#v error=%v", result, operator.lastCreateTopicRequest, err)
	}
	if _, err := service.PreviewCreatePartitions(context.Background(), PreviewCreatePartitionsRequest{Name: "orders", TotalPartitions: 6}); err != nil || !operator.lastCreatePartitionsRequest.ValidateOnly {
		t.Fatalf("partitions request=%#v error=%v", operator.lastCreatePartitionsRequest, err)
	}
	if _, err := service.PreviewAlterTopicConfigs(context.Background(), PreviewAlterTopicConfigsRequest{Name: "orders", Set: map[string]string{"retention.ms": "1000"}, Delete: []string{"cleanup.policy"}}); err != nil || !operator.lastAlterTopicConfigsRequest.ValidateOnly {
		t.Fatalf("configs request=%#v error=%v", operator.lastAlterTopicConfigsRequest, err)
	}
}

func TestTopicServiceApplyUsesDurableManager(t *testing.T) {
	manager := &grpcTopicOperationManagerFake{}
	service := newAuthorizedTopicService(&fakeKafkaReader{}, manager)
	if _, err := service.ApplyCreateTopic(context.Background(), ApplyCreateTopicRequest{PreviewCreateTopicRequest: PreviewCreateTopicRequest{Name: "orders", Partitions: 3, ReplicationFactor: 2}}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	operation, err := service.ApplyCreateTopic(context.Background(), ApplyCreateTopicRequest{PreviewCreateTopicRequest: PreviewCreateTopicRequest{Name: "orders", Partitions: 3, ReplicationFactor: 2}, IdempotencyKey: "topic-create-1"})
	if err != nil || operation.ID != "topic-operation" || manager.identity.IdempotencyKey != "topic-create-1" || manager.operation != operations.OperationTopicCreate {
		t.Fatalf("operation=%#v manager=%#v err=%v", operation, manager, err)
	}
	if _, err = service.DeleteTopic(context.Background(), DeleteTopicRequest{Name: "orders", Confirmation: "wrong", IdempotencyKey: "topic-delete-1"}); err == nil {
		t.Fatal("wrong delete confirmation accepted")
	}
	if _, err = service.DeleteTopic(context.Background(), DeleteTopicRequest{Name: "orders", Confirmation: "orders", IdempotencyKey: "topic-delete-1"}); err != nil || manager.operation != operations.OperationTopicDelete {
		t.Fatalf("delete operation=%s err=%v", manager.operation, err)
	}
}

func newAuthorizedTopicService(operator KafkaTopicOperator, manager TopicOperationManager) TopicService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewTopicService(TopicServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Manager: manager,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcTopicOperationManagerFake struct {
	identity  operations.RequestIdentity
	operation string
}

func (f *grpcTopicOperationManagerFake) result(identity operations.RequestIdentity, operation string) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	f.identity, f.operation = identity, operation
	return storage.OperationRecord{ID: "topic-operation", Operation: operation, Status: storage.OperationSucceeded}, kafka.OperationResult{}, true, nil
}
func (f *grpcTopicOperationManagerFake) SubmitCreateTopic(_ context.Context, identity operations.RequestIdentity, _ kafka.CreateTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationTopicCreate)
}
func (f *grpcTopicOperationManagerFake) SubmitDeleteTopic(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteTopicRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationTopicDelete)
}
func (f *grpcTopicOperationManagerFake) SubmitCreatePartitions(_ context.Context, identity operations.RequestIdentity, _ kafka.CreatePartitionsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationTopicPartitions)
}
func (f *grpcTopicOperationManagerFake) SubmitAlterTopicConfigs(_ context.Context, identity operations.RequestIdentity, _ kafka.AlterTopicConfigsRequest) (storage.OperationRecord, kafka.OperationResult, bool, error) {
	return f.result(identity, operations.OperationTopicConfig)
}
