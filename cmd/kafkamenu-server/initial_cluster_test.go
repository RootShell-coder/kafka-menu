package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

type fakeInitialClusterStore struct {
	cluster   storage.Cluster
	endpoints []storage.PlatformEndpoint
	err       error
}

func (f *fakeInitialClusterStore) SeedInitialCluster(_ context.Context, cluster storage.Cluster, endpoints []storage.PlatformEndpoint) (bool, error) {
	f.cluster = cluster
	f.endpoints = endpoints
	return f.err == nil, f.err
}

func TestSeedInitialClusterMapsRuntimeConfiguration(t *testing.T) {
	store := &fakeInitialClusterStore{}
	cfg := serverConfig{
		SchemaURL: "http://schema-registry:8081",
		KSQLDBURL: "http://ksqldb:8088",
		KafkaCluster: kafka.ClusterConfig{
			ID:               "local-kafka",
			Name:             "Local Kafka",
			BootstrapServers: []string{"kafka-1:29092", "kafka-2:29092"},
			TLSEnabled:       true,
			SASLMechanism:    "SCRAM-SHA-512",
			SecretRef:        "postgres:kafka/local-kafka",
			ReadOnly:         true,
		},
	}

	if err := seedInitialCluster(context.Background(), store, cfg); err != nil {
		t.Fatalf("seed initial cluster: %v", err)
	}
	got := store.cluster
	if got.ID != "local-kafka" || got.Name != "Local Kafka" || got.BootstrapServers != "kafka-1:29092,kafka-2:29092" {
		t.Fatalf("unexpected initial cluster identity: %#v", got)
	}
	if !got.Enabled || !got.ReadOnly || !got.TLSEnabled || got.SASLMechanism != "SCRAM-SHA-512" {
		t.Fatalf("unexpected initial cluster policy: %#v", got)
	}
	if got.SecretRef != cfg.KafkaCluster.SecretRef || len(store.endpoints) != 2 {
		t.Fatalf("unexpected initial cluster integrations: %#v", got)
	}
	if store.endpoints[0].Kind != storage.PlatformSchemaRegistry || store.endpoints[0].URL != cfg.SchemaURL || store.endpoints[1].Kind != storage.PlatformKSQLDB || store.endpoints[1].URL != cfg.KSQLDBURL {
		t.Fatalf("unexpected initial platform endpoints: %#v", store.endpoints)
	}
}

func TestSeedInitialClusterWrapsStorageError(t *testing.T) {
	store := &fakeInitialClusterStore{err: errors.New("database unavailable")}
	err := seedInitialCluster(context.Background(), store, serverConfig{KafkaCluster: kafka.ClusterConfig{
		ID: "local-kafka", Name: "Local Kafka", BootstrapServers: []string{"kafka:9092"},
	}})
	if err == nil || !strings.Contains(err.Error(), "seed initial Kafka cluster") {
		t.Fatalf("error = %v, want wrapped seed error", err)
	}
}
