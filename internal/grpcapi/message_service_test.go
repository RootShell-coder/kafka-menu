package grpcapi

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeDeleteRecordsPreviewCodec struct {
	request kafka.DeleteRecordsRequest
}

func (f *fakeDeleteRecordsPreviewCodec) Issue(context.Context, kafka.ClusterConfig, kafka.DeleteRecordsResult) (string, time.Time, error) {
	return "signed-preview", time.Unix(1000, 0), nil
}

func (f *fakeDeleteRecordsPreviewCodec) Verify(_ context.Context, _ kafka.ClusterConfig, token, topic string) (kafka.DeleteRecordsRequest, error) {
	if token != "signed-preview" || topic != "orders" {
		return kafka.DeleteRecordsRequest{}, fmt.Errorf("unexpected preview confirmation")
	}
	return f.request, nil
}

func TestMessageServiceProduceMapsBytesAndAutomaticPartition(t *testing.T) {
	manager := &grpcProduceManagerFake{}
	service := newAuthorizedProduceService(manager)
	response, err := service.ProduceMessage(context.Background(), ProduceMessageRequest{Topic: "orders", Key: []byte("key"), Value: []byte("value"), Headers: []MessageHeader{{Key: "trace", Value: []byte("id")}}, IdempotencyKey: "produce-1"})
	if err != nil {
		t.Fatalf("produce message: %v", err)
	}
	if response.ID != "produce-operation" || manager.single.Partition != -1 || string(manager.single.Headers["trace"]) != "id" || manager.identity.IdempotencyKey != "produce-1" {
		t.Fatalf("unexpected response=%#v manager=%#v", response, manager)
	}
}

func TestMessageServiceProduceBatchMapsPerMessageResults(t *testing.T) {
	partition := int32(1)
	manager := &grpcProduceManagerFake{}
	service := newAuthorizedProduceService(manager)
	response, err := service.ProduceMessageBatch(context.Background(), ProduceMessageBatchRequest{Messages: []ProduceMessageInput{{Topic: "orders", Value: []byte("one"), Partition: &partition}}, IdempotencyKey: "produce-batch-1"})
	if err != nil {
		t.Fatalf("produce batch: %v", err)
	}
	if response.ID != "produce-batch-operation" || len(manager.batch.Messages) != 1 || manager.batch.Messages[0].Partition != 1 {
		t.Fatalf("unexpected response=%#v manager=%#v", response, manager)
	}
}

func TestMessageServiceDeleteRecordsRequiresPreviewCodec(t *testing.T) {
	operator := &fakeKafkaReader{deleteRecordsResult: kafka.DeleteRecordsResult{
		Operation: kafka.NewOperationResult("topic.delete_records", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition_records", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusPreviewed}}),
		Topic:     "orders", Partitions: []kafka.DeleteRecordsPartitionResult{{Partition: 0, CurrentOldest: 10, LogEnd: 100, BeforeOffset: 42}},
	}}
	codec := &fakeDeleteRecordsPreviewCodec{request: kafka.DeleteRecordsRequest{Topic: "orders", Partitions: []kafka.DeleteRecordsPartitionRequest{{Partition: 0, BeforeOffset: 42}}}}
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	manager := &grpcDeleteRecordsManagerFake{}
	service := NewMessageService(MessageServiceOptions{Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}), Kafka: operator, Previews: codec, DeleteManager: manager, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}}})
	preview, err := service.PreviewDeleteRecords(context.Background(), PreviewDeleteRecordsRequest{Topic: "orders", Partitions: []DeleteRecordsPartition{{Partition: 0, BeforeOffset: 42}}})
	if err != nil || preview.PreviewToken != "signed-preview" || !operator.lastDeleteRecordsRequest.PreviewOnly {
		t.Fatalf("preview=%#v request=%#v error=%v", preview, operator.lastDeleteRecordsRequest, err)
	}
	operator.deleteRecordsResult.Operation = kafka.NewOperationResult("topic.delete_records", []kafka.TargetResult{{Target: kafka.OperationTarget{Type: "topic_partition_records", Topic: "orders", Partition: 0, HasPartition: true}, Status: kafka.OperationStatusSubmitted}})
	apply, err := service.ApplyDeleteRecords(context.Background(), ApplyDeleteRecordsRequest{PreviewToken: preview.PreviewToken, ConfirmTopic: "orders", IdempotencyKey: "delete-records-1"})
	if err != nil || apply.ID != "delete-records-operation" || manager.identity.IdempotencyKey != "delete-records-1" || manager.request.PreviewOnly {
		t.Fatalf("apply=%#v manager=%#v error=%v", apply, manager, err)
	}
}

type grpcDeleteRecordsManagerFake struct {
	identity operations.RequestIdentity
	request  kafka.DeleteRecordsRequest
}

func newAuthorizedProduceService(manager ProduceOperationManager) MessageService {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	return NewMessageService(MessageServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    &fakeKafkaReader{}, ProduceManager: manager,
		Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}},
	})
}

type grpcProduceManagerFake struct {
	identity operations.RequestIdentity
	single   kafka.ProduceMessageRequest
	batch    kafka.ProduceMessageBatchRequest
}

func (f *grpcProduceManagerFake) SubmitProduceMessage(_ context.Context, identity operations.RequestIdentity, request kafka.ProduceMessageRequest) (storage.OperationRecord, kafka.ProduceMessageResult, bool, error) {
	f.identity, f.single = identity, request
	return storage.OperationRecord{ID: "produce-operation", Operation: operations.OperationMessageProduce, Status: storage.OperationSucceeded}, kafka.ProduceMessageResult{}, true, nil
}
func (f *grpcProduceManagerFake) SubmitProduceMessageBatch(_ context.Context, identity operations.RequestIdentity, request kafka.ProduceMessageBatchRequest) (storage.OperationRecord, kafka.ProduceMessageBatchResult, bool, error) {
	f.identity, f.batch = identity, request
	return storage.OperationRecord{ID: "produce-batch-operation", Operation: operations.OperationMessageProduceBatch, Status: storage.OperationSucceeded}, kafka.ProduceMessageBatchResult{}, true, nil
}

func (f *grpcDeleteRecordsManagerFake) SubmitDeleteRecords(_ context.Context, identity operations.RequestIdentity, request kafka.DeleteRecordsRequest) (storage.OperationRecord, kafka.DeleteRecordsResult, bool, error) {
	f.identity, f.request = identity, request
	return storage.OperationRecord{ID: "delete-records-operation", Operation: operations.OperationDeleteRecords, Status: storage.OperationSubmitted}, kafka.DeleteRecordsResult{}, true, nil
}
