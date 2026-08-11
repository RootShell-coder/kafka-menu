package grpcapi

import (
	"context"
	"errors"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestClusterServiceListClustersDoesNotExposeSecretRefs(t *testing.T) {
	service := NewClusterService(ClusterServiceOptions{
		Store: fakeClusterStore{clusters: []storage.Cluster{{
			ID:               "prod",
			Name:             "Production",
			BootstrapServers: "kafka-1:9092,kafka-2:9092",
			KafkaVersion:     "4.0.0",
			SecretRef:        "secret-prod",
			ReadOnly:         true,
			Enabled:          true,
		}}},
	})

	response, err := service.ListClusters(context.Background(), ListClustersRequest{})
	if err != nil {
		t.Fatalf("list clusters: %v", err)
	}
	if response.Page.TotalSize != 1 {
		t.Fatalf("total size = %d, want 1", response.Page.TotalSize)
	}
	if len(response.SupportedKafkaVersions) == 0 || response.SupportedKafkaVersions[0] != kafka.SupportedKafkaVersions()[0] {
		t.Fatalf("supported Kafka versions = %#v", response.SupportedKafkaVersions)
	}
	cluster := response.Clusters[0]
	if cluster.ID != "prod" || cluster.BootstrapServers != "kafka-1:9092,kafka-2:9092" {
		t.Fatalf("unexpected cluster row: %#v", cluster)
	}
}

func TestClusterServiceTestClusterUsesStoredKafkaConfig(t *testing.T) {
	kafkaReader := &fakeKafkaReader{info: kafka.ClusterInfo{
		ClusterName:  "Production",
		ControllerID: 3,
		Brokers:      []kafka.Broker{{ID: 1}, {ID: 2}},
		Topics:       []kafka.TopicSummary{{Name: "orders", PartitionCount: 6}},
	}}
	service := NewClusterService(ClusterServiceOptions{
		Store: fakeClusterStore{clusters: []storage.Cluster{{
			ID:               "prod",
			Name:             "Production",
			BootstrapServers: "kafka-1:9092,kafka-2:9092",
			KafkaVersion:     "4.0.0",
			SecretRef:        "secret-prod",
			ReadOnly:         true,
			Enabled:          true,
		}}},
		Kafka: kafkaReader,
	})

	response, err := service.TestCluster(context.Background(), TestClusterRequest{Cluster: ClusterRef{ID: "prod"}})
	if err != nil {
		t.Fatalf("test cluster: %v", err)
	}
	if !response.Success {
		t.Fatalf("success = false, error = %q", response.Error)
	}
	if kafkaReader.lastConfig.SecretRef != "secret-prod" {
		t.Fatalf("service call should keep secret ref internally, got %q", kafkaReader.lastConfig.SecretRef)
	}
	if response.Overview.TopicCount != 1 || !response.Overview.ReadOnly {
		t.Fatalf("unexpected overview: %#v", response.Overview)
	}
}

func TestClusterServiceSelectClusterUsesTrustedSessionAndAuthorizationAudit(t *testing.T) {
	cluster := storage.Cluster{ID: "prod", Name: "Production", BootstrapServers: "kafka-1:9092", KafkaVersion: "4.0.0", Enabled: true}
	store := &fakeSessionClusterMutationStore{clusters: map[string]storage.Cluster{cluster.ID: cluster}, selectedBySession: map[string]string{}}
	service := NewClusterService(ClusterServiceOptions{
		Store:                   fakeClusterStore{clusters: []storage.Cluster{cluster}},
		SessionClusterMutations: store,
		SelectionAuthorizer: fakeClusterSelectionAuthorizer{sessionID: "trusted-session", event: storage.AuditEvent{
			PrincipalSource: "local",
			PrincipalID:     "root",
			Capability:      "cluster.manage",
			DecisionCode:    "allowed",
			RequestJSON:     `{"id":"prod"}`,
		}},
	})

	response, err := service.SelectCluster(context.Background(), SelectClusterRequest{Cluster: ClusterRef{ID: cluster.ID}})
	if err != nil {
		t.Fatalf("select cluster: %v", err)
	}
	if response.ID != cluster.ID || store.selectedBySession["trusted-session"] != cluster.ID {
		t.Fatalf("unexpected selected cluster=%#v selections=%#v", response, store.selectedBySession)
	}
	if len(store.events) != 1 {
		t.Fatalf("activation audit events=%#v", store.events)
	}
	event := store.events[0]
	if event.Operation != "cluster.select" || event.ClusterID != cluster.ID || event.TargetName != cluster.ID || !event.Success {
		t.Fatalf("selection audit was not normalized: %#v", event)
	}
}

func TestClusterServiceSelectClusterRejectsDisabledOrUnconfiguredService(t *testing.T) {
	disabled := storage.Cluster{ID: "disabled", Name: "Disabled", BootstrapServers: "kafka:9092", KafkaVersion: "4.0.0", Enabled: false}
	service := NewClusterService(ClusterServiceOptions{
		Store:                   fakeClusterStore{clusters: []storage.Cluster{disabled}},
		SessionClusterMutations: &fakeSessionClusterMutationStore{clusters: map[string]storage.Cluster{disabled.ID: disabled}, selectedBySession: map[string]string{}},
		SelectionAuthorizer:     fakeClusterSelectionAuthorizer{sessionID: "trusted-session"},
	})
	if _, err := service.SelectCluster(context.Background(), SelectClusterRequest{Cluster: ClusterRef{ID: disabled.ID}}); !errors.Is(err, storage.ErrClusterDisabled) {
		t.Fatalf("disabled selection error=%v, want ErrClusterDisabled", err)
	}
	if _, err := NewClusterService(ClusterServiceOptions{}).SelectCluster(context.Background(), SelectClusterRequest{Cluster: ClusterRef{ID: "missing"}}); err == nil {
		t.Fatal("expected unconfigured session cluster service to fail")
	}
}

func TestClusterServiceRejectsStoredClusterWithoutKafkaVersion(t *testing.T) {
	cluster := storage.Cluster{ID: "legacy", Name: "Legacy", BootstrapServers: "kafka:9092", Enabled: true}
	service := NewClusterService(ClusterServiceOptions{
		Store: fakeClusterStore{clusters: []storage.Cluster{cluster}},
		Kafka: &fakeKafkaReader{},
	})
	if _, err := service.TestCluster(context.Background(), TestClusterRequest{Cluster: ClusterRef{ID: cluster.ID}}); err == nil {
		t.Fatal("stored cluster without Kafka version was accepted")
	}
}
