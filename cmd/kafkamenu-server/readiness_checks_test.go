package main

import (
	"context"
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/ksqldb"
	"github.com/RootShell-coder/kafka-menu/internal/schemaregistry"
)

func TestConfigureReadinessUsesConfiguredDependencies(t *testing.T) {
	kafkaProbe := &fakeReadinessKafka{}
	schemaProbe := &fakeReadinessSchema{}
	ksqlProbe := &fakeReadinessKSQL{}
	cfg := serverConfig{
		KafkaCluster:           kafka.ClusterConfig{ID: "local", Name: "Local", BootstrapServers: []string{"kafka:9092"}},
		SchemaURL:              "http://schema:8081",
		KSQLDBURL:              "http://ksql:8088",
		ReadinessTimeout:       3 * time.Second,
		RequireKafkaReadiness:  true,
		RequireSchemaReadiness: true,
		RequireKSQLReadiness:   true,
	}
	deps := configureReadiness(cfg, serverDependencies{}, kafkaProbe, schemaProbe, ksqlProbe)
	if len(deps.Checks) != 3 || deps.Timeout != cfg.ReadinessTimeout {
		t.Fatalf("unexpected readiness dependencies: %#v", deps)
	}
	for _, check := range deps.Checks {
		if err := check(context.Background()); err != nil {
			t.Fatalf("run readiness check: %v", err)
		}
	}
	if kafkaProbe.cluster.ID != "local" || schemaProbe.config.URL != cfg.SchemaURL || ksqlProbe.config.URL != cfg.KSQLDBURL {
		t.Fatalf("unexpected readiness configurations: kafka=%#v schema=%#v ksql=%#v", kafkaProbe.cluster, schemaProbe.config, ksqlProbe.config)
	}
}

type fakeReadinessKafka struct {
	cluster kafka.ClusterConfig
}

func (f *fakeReadinessKafka) TestConnection(_ context.Context, cluster kafka.ClusterConfig) (kafka.ClusterInfo, error) {
	f.cluster = cluster
	return kafka.ClusterInfo{}, nil
}

type fakeReadinessSchema struct {
	config schemaregistry.Config
}

func (f *fakeReadinessSchema) ListSubjects(_ context.Context, config schemaregistry.Config) ([]schemaregistry.Subject, error) {
	f.config = config
	return nil, nil
}

type fakeReadinessKSQL struct {
	config ksqldb.Config
}

func (f *fakeReadinessKSQL) ServerInfo(_ context.Context, config ksqldb.Config) (ksqldb.ServerInfo, error) {
	f.config = config
	return ksqldb.ServerInfo{}, nil
}
