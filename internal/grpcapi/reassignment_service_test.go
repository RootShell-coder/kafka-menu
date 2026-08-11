package grpcapi

import (
	"context"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestReassignmentServiceUsesTrustedIdentityAndPreview(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	operator := &grpcReassignmentFake{plan: kafka.PartitionReassignmentPlan{Topic: "orders", Changes: []kafka.PartitionReassignmentPlanChange{{Partition: 0, CurrentReplicas: []int32{1}, TargetReplicas: []int32{2}}}}}
	manager := &grpcReassignmentManagerFake{}
	codec := &grpcReassignmentCodecFake{}
	authorizer := grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "oidc:test", PrincipalID: "subject-1", RequestID: "request-1"}}
	service := NewReassignmentService(ReassignmentServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Manager: manager, Authorizer: authorizer, Previews: codec,
	})

	preview, err := service.PreviewReassignment(context.Background(), PreviewReassignmentRequest{Cluster: ClusterRef{ID: "local"}, Topic: "orders", Changes: []ReassignmentChange{{Partition: 0, TargetReplicas: []int32{2}}}})
	if err != nil || preview.PreviewToken != "signed-preview" || codec.issuedIdentity.PrincipalID != "subject-1" || codec.issuedIdentity.ClusterID != "local" {
		t.Fatalf("preview=%#v identity=%#v err=%v", preview, codec.issuedIdentity, err)
	}

	operation, err := service.StartReassignment(context.Background(), StartReassignmentRequest{Cluster: ClusterRef{ID: "local"}, PreviewToken: preview.PreviewToken, ConfirmTopic: "orders", IdempotencyKey: "grpc-request-1"})
	if err != nil || operation.ID != "operation-1" || !operation.Created || manager.identity.PrincipalID != "subject-1" || manager.identity.IdempotencyKey != "grpc-request-1" {
		t.Fatalf("operation=%#v identity=%#v err=%v", operation, manager.identity, err)
	}
}

func TestReassignmentServiceRejectsMissingIdempotencyAndWrongCancelConfirmation(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	service := NewReassignmentService(ReassignmentServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Manager:  &grpcReassignmentManagerFake{}, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "local-root", PrincipalID: "root"}}, Previews: &grpcReassignmentCodecFake{},
	})
	if _, err := service.StartReassignment(context.Background(), StartReassignmentRequest{}); err == nil {
		t.Fatal("missing idempotency key accepted")
	}
	if _, err := service.CancelReassignment(context.Background(), CancelReassignmentRequest{Topic: "orders", Partitions: []int32{1, 0}, Confirmation: "orders", IdempotencyKey: "cancel-1"}); err == nil {
		t.Fatal("wrong cancellation confirmation accepted")
	}
}

func TestReassignmentServiceListsFilteredCursorPage(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	operator := &grpcReassignmentFake{reassignments: []kafka.PartitionReassignment{{Topic: "orders", Partition: 0}, {Topic: "payments", Partition: 1}, {Topic: "orders", Partition: 2, ProgressAvailable: true, ProgressPercent: 37, CopiedBytes: 370, EstimatedBytes: 1000}}}
	service := NewReassignmentService(ReassignmentServiceOptions{
		Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Kafka:    operator, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "oidc:test", PrincipalID: "subject-1"}},
	})
	page, err := service.ListReassignments(context.Background(), ListReassignmentsRequest{Cluster: ClusterRef{ID: "local"}, Page: PageRequest{PageSize: 1, Filter: "orders", Sort: "partition desc"}})
	if err != nil || page.Page.TotalSize != 2 || len(page.Reassignments) != 1 || page.Reassignments[0].Partition != 2 || page.Page.NextPageToken == "" {
		t.Fatalf("page=%#v err=%v", page, err)
	}
	if !page.Reassignments[0].ProgressAvailable || page.Reassignments[0].ProgressPercent != 37 || page.Reassignments[0].CopiedBytes != 370 {
		t.Fatalf("progress=%#v", page.Reassignments[0])
	}
}

func TestReassignmentServiceListsDurableOperationsWithKeysetCursor(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	record := grpcDurableRecord()
	store := &grpcOperationPageStore{page: storage.OperationPage{Operations: []storage.OperationRecord{record}, Total: 2, Next: &record}}
	service := NewReassignmentService(ReassignmentServiceOptions{
		Clusters:   NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}),
		Operations: store, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "oidc:test", PrincipalID: "subject-1"}},
	})
	page, err := service.ListOperations(context.Background(), ListOperationsRequest{Cluster: ClusterRef{ID: "local"}, Page: PageRequest{PageSize: 1, Filter: "reassignment", Sort: "updated desc"}})
	if err != nil || page.Page.TotalSize != 2 || len(page.Operations) != 1 || page.Page.NextPageToken == "" {
		t.Fatalf("page=%#v err=%v", page, err)
	}
	if store.request.ClusterID != "local" || store.request.PrincipalID != "subject-1" || !store.request.Descending || store.request.Filter != "reassignment" {
		t.Fatalf("storage request=%#v", store.request)
	}
}

type grpcReassignmentFake struct {
	plan          kafka.PartitionReassignmentPlan
	reassignments []kafka.PartitionReassignment
}

type grpcOperationPageStore struct {
	request storage.OperationListRequest
	page    storage.OperationPage
}

func (f *grpcOperationPageStore) ListOperations(context.Context, string, string, string, int) ([]storage.OperationRecord, error) {
	return f.page.Operations, nil
}
func (f *grpcOperationPageStore) ListOperationsPage(_ context.Context, request storage.OperationListRequest) (storage.OperationPage, error) {
	f.request = request
	return f.page, nil
}

func (f *grpcReassignmentFake) PlanPartitionReassignment(context.Context, kafka.ClusterConfig, kafka.PartitionReassignmentRequest) (kafka.PartitionReassignmentPlan, error) {
	return f.plan, nil
}
func (f *grpcReassignmentFake) ListPartitionReassignments(context.Context, kafka.ClusterConfig) ([]kafka.PartitionReassignment, error) {
	return f.reassignments, nil
}

type grpcReassignmentManagerFake struct{ identity operations.RequestIdentity }

func (f *grpcReassignmentManagerFake) SubmitAlter(_ context.Context, identity operations.RequestIdentity, _ kafka.PartitionReassignmentPlan) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitCancel(_ context.Context, identity operations.RequestIdentity, _ kafka.CancelPartitionReassignmentsRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitPreferredLeaders(_ context.Context, identity operations.RequestIdentity, _ kafka.ElectPreferredLeadersRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}

func (f *grpcReassignmentManagerFake) SubmitUncleanLeaders(_ context.Context, identity operations.RequestIdentity, _ kafka.ElectUncleanLeadersRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return storage.OperationRecord{ID: "op-unclean", Operation: operations.OperationUncleanLeader, Status: storage.OperationSubmitted}, true, nil
}
func (f *grpcReassignmentManagerFake) SubmitClusterFeatureUpdates(_ context.Context, identity operations.RequestIdentity, _ kafka.ClusterFeatureUpdatePlan) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitConsumerOffsetReset(_ context.Context, identity operations.RequestIdentity, _ kafka.ResetConsumerGroupOffsetsRequest, _ kafka.ResetConsumerGroupOffsetsResult) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitConsumerOffsetDelete(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteConsumerGroupOffsetRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitConsumerGroupDelete(_ context.Context, identity operations.RequestIdentity, _ kafka.DeleteConsumerGroupRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}
func (f *grpcReassignmentManagerFake) SubmitConsumerRemoveMembers(_ context.Context, identity operations.RequestIdentity, _ kafka.RemoveConsumerGroupMembersRequest) (storage.OperationRecord, bool, error) {
	f.identity = identity
	return grpcDurableRecord(), true, nil
}

type grpcReassignmentAuthorizerFake struct{ identity operations.RequestIdentity }

func (f grpcReassignmentAuthorizerFake) AuthorizeKafkaMutation(context.Context, storage.Cluster, string, string) (operations.RequestIdentity, error) {
	return f.identity, nil
}

type grpcReassignmentCodecFake struct {
	issuedIdentity operations.RequestIdentity
	plan           kafka.PartitionReassignmentPlan
}

func (f *grpcReassignmentCodecFake) Issue(_ context.Context, identity operations.RequestIdentity, plan kafka.PartitionReassignmentPlan) (string, time.Time, error) {
	f.issuedIdentity, f.plan = identity, plan
	return "signed-preview", time.Now().Add(time.Minute), nil
}
func (f *grpcReassignmentCodecFake) Verify(_ context.Context, _ operations.RequestIdentity, _ string) (kafka.PartitionReassignmentPlan, error) {
	return f.plan, nil
}

func grpcDurableRecord() storage.OperationRecord {
	now := time.Now().UTC()
	return storage.OperationRecord{ID: "operation-1", Operation: operations.OperationReassignmentAlter, Status: storage.OperationSubmitted, ClusterID: "local", ClusterName: "Local", PrincipalSource: "oidc:test", PrincipalID: "subject-1", TargetJSON: `{}`, ResultJSON: `{}`, CreatedAt: now, UpdatedAt: now}
}
