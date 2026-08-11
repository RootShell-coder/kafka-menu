package grpcapi

import (
	"context"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/operations"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestClusterFeatureServicePreviewAndApplyUseTrustedIdentity(t *testing.T) {
	cluster := storage.Cluster{ID: "local", Name: "Local", BootstrapServers: "localhost:9092", KafkaVersion: "4.0.0", Enabled: true}
	plan := kafka.ClusterFeatureUpdatePlan{Epoch: 7, Updates: []kafka.ClusterFeaturePlannedUpdate{{Name: "metadata.version", SupportedMin: 1, SupportedMax: 5, CurrentFinalized: 3, TargetLevel: 4}}}
	operator := grpcClusterFeatureOperatorFake{plan: plan}
	manager := &grpcReassignmentManagerFake{}
	codec := &grpcClusterFeatureCodecFake{}
	service := NewClusterFeatureService(ClusterFeatureServiceOptions{Clusters: NewClusterService(ClusterServiceOptions{Store: fakeClusterStore{clusters: []storage.Cluster{cluster}}}), Kafka: operator, Manager: manager, Authorizer: grpcReassignmentAuthorizerFake{identity: operations.RequestIdentity{PrincipalSource: "oidc:test", PrincipalID: "subject-1"}}, Previews: codec})
	preview, err := service.PreviewUpdateFeatures(context.Background(), PreviewUpdateFeaturesRequest{Cluster: ClusterRef{ID: "local"}, Updates: []ClusterFeatureUpdate{{Name: "metadata.version", TargetLevel: 4}}})
	if err != nil || preview.PreviewToken != "feature-preview" || preview.Confirmation != "UPDATE FEATURES epoch=7 metadata.version=4" || codec.identity.PrincipalID != "subject-1" {
		t.Fatalf("preview=%#v identity=%#v err=%v", preview, codec.identity, err)
	}
	operation, err := service.ApplyUpdateFeatures(context.Background(), ApplyUpdateFeaturesRequest{Cluster: ClusterRef{ID: "local"}, PreviewToken: preview.PreviewToken, Confirmation: preview.Confirmation, IdempotencyKey: "feature-1"})
	if err != nil || operation.ID == "" || manager.identity.IdempotencyKey != "feature-1" {
		t.Fatalf("operation=%#v identity=%#v err=%v", operation, manager.identity, err)
	}
}

type grpcClusterFeatureOperatorFake struct {
	plan kafka.ClusterFeatureUpdatePlan
}

func (f grpcClusterFeatureOperatorFake) PlanClusterFeatureUpdates(context.Context, kafka.ClusterConfig, []kafka.ClusterFeatureUpdate) (kafka.ClusterFeatureUpdatePlan, error) {
	return f.plan, nil
}

type grpcClusterFeatureCodecFake struct {
	identity operations.RequestIdentity
	plan     kafka.ClusterFeatureUpdatePlan
}

func (f *grpcClusterFeatureCodecFake) Issue(_ context.Context, identity operations.RequestIdentity, plan kafka.ClusterFeatureUpdatePlan) (string, time.Time, error) {
	f.identity, f.plan = identity, plan
	return "feature-preview", time.Now().Add(time.Minute), nil
}
func (f *grpcClusterFeatureCodecFake) Verify(context.Context, operations.RequestIdentity, string) (kafka.ClusterFeatureUpdatePlan, error) {
	return f.plan, nil
}
