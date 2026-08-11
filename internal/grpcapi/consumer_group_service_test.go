package grpcapi

import (
	"context"
	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
	"testing"
	"time"
)

func TestConsumerGroupServiceOffsetPreviewAndApply(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	preview := kafka.ResetConsumerGroupOffsetsResult{GroupID: "workers", Mode: kafka.OffsetResetLatest, PreviewOnly: true, Offsets: []kafka.ConsumerGroupOffsetReset{{GroupID: "workers", Topic: "orders", Partition: 0, Current: 1, LogEnd: 9, NewOffset: 9}}}
	codec := &grpcConsumerPreviewCodecFake{}
	manager := &grpcReassignmentManagerFake{}
	service := NewConsumerGroupService(ConsumerGroupServiceOptions{Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}), Kafka: grpcConsumerOperatorFake{preview: preview}, Manager: manager, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "oidc:test", PrincipalID: "subject-1"}}, Previews: codec})
	plan, err := service.PreviewOffsetReset(context.Background(), PreviewConsumerOffsetResetRequest{Cluster: ClusterRef{ID: "local"}, GroupID: "workers", Topic: "orders", Mode: "latest"})
	if err != nil || plan.PreviewToken != "consumer-preview" || plan.Confirmation != "RESET workers 1 OFFSETS" {
		t.Fatalf("plan=%#v err=%v", plan, err)
	}
	operation, err := service.ApplyOffsetReset(context.Background(), ApplyConsumerOffsetResetRequest{Cluster: ClusterRef{ID: "local"}, GroupID: "workers", PreviewToken: plan.PreviewToken, Confirmation: plan.Confirmation, IdempotencyKey: "consumer-001"})
	if err != nil || operation.ID == "" || manager.identity.IdempotencyKey != "consumer-001" {
		t.Fatalf("operation=%#v identity=%#v err=%v", operation, manager.identity, err)
	}
}

type grpcConsumerOperatorFake struct {
	preview kafka.ResetConsumerGroupOffsetsResult
}

func (f grpcConsumerOperatorFake) ResetConsumerGroupOffsets(context.Context, kafka.ClusterConfig, kafka.ResetConsumerGroupOffsetsRequest) (kafka.ResetConsumerGroupOffsetsResult, error) {
	return f.preview, nil
}

type grpcConsumerPreviewCodecFake struct {
	request kafka.ResetConsumerGroupOffsetsRequest
	preview kafka.ResetConsumerGroupOffsetsResult
}

func (f *grpcConsumerPreviewCodecFake) Issue(_ context.Context, _ operations.RequestIdentity, request kafka.ResetConsumerGroupOffsetsRequest, preview kafka.ResetConsumerGroupOffsetsResult) (string, time.Time, error) {
	f.request, f.preview = request, preview
	return "consumer-preview", time.Now().Add(time.Minute), nil
}
func (f *grpcConsumerPreviewCodecFake) Verify(context.Context, operations.RequestIdentity, string) (kafka.ResetConsumerGroupOffsetsRequest, kafka.ResetConsumerGroupOffsetsResult, error) {
	return f.request, f.preview, nil
}
