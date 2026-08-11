package kafka

import (
	"testing"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func TestConfigFromStoredCluster(t *testing.T) {
	cfg := ConfigFromStoredCluster(storage.Cluster{
		ID:               "local",
		Name:             "Local",
		BootstrapServers: "localhost:9092, localhost:9093",
		TLSEnabled:       true,
		TLSServerName:    "kafka.example.com",
		TLSMinVersion:    "1.3",
		ClientID:         "kafkamenu-test", RackID: "rack-a", MetadataRefresh: time.Minute, MetadataRetryMax: 5, MetadataBackoff: 300 * time.Millisecond, DialTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second,
		ProduceRequiredAcks: "all", ProduceIdempotence: "enabled", ProduceRetryMax: 7, ProduceRetryBackoff: 250 * time.Millisecond, ProduceCompression: "zstd", ProducePartitioner: "random", ProduceMaxRecordBytes: 2_000_000, ProduceMaxRequestBytes: 4_000_000,
		SASLMechanism: "PLAIN",
		SecretRef:     "postgres:kafka/local",
		ReadOnly:      true,
	}, 5*time.Second)

	if cfg.ID != "local" || cfg.Name != "Local" {
		t.Fatalf("unexpected identity: %#v", cfg)
	}
	if len(cfg.BootstrapServers) != 2 {
		t.Fatalf("expected 2 bootstrap servers, got %#v", cfg.BootstrapServers)
	}
	if !cfg.TLSEnabled || !cfg.ReadOnly {
		t.Fatalf("expected TLS and readonly flags to be copied: %#v", cfg)
	}
	if cfg.TLSServerName != "kafka.example.com" || cfg.TLSMinVersion != "1.3" {
		t.Fatalf("unexpected TLS policy: %#v", cfg)
	}
	if cfg.ClientID != "kafkamenu-test" || cfg.RackID != "rack-a" || cfg.MetadataRefresh != time.Minute || cfg.MetadataRetryMax != 5 || cfg.MetadataBackoff != 300*time.Millisecond || cfg.DialTimeout != 2*time.Second || cfg.ReadTimeout != 3*time.Second || cfg.WriteTimeout != 4*time.Second {
		t.Fatalf("unexpected connection policy: %#v", cfg)
	}
	if cfg.ProduceRequiredAcks != "all" || cfg.ProduceIdempotence != "enabled" || cfg.ProduceRetryMax != 7 || cfg.ProduceRetryBackoff != 250*time.Millisecond || cfg.ProduceCompression != "zstd" || cfg.ProducePartitioner != "random" || cfg.ProduceMaxRecordBytes != 2_000_000 || cfg.ProduceMaxRequestBytes != 4_000_000 {
		t.Fatalf("unexpected produce policy: %#v", cfg)
	}
	if cfg.SASLMechanism != "PLAIN" {
		t.Fatalf("unexpected SASL mechanism: %q", cfg.SASLMechanism)
	}
	if cfg.SecretRef != "postgres:kafka/local" {
		t.Fatalf("unexpected secret ref: %q", cfg.SecretRef)
	}
	if cfg.Timeout != 5*time.Second {
		t.Fatalf("unexpected timeout: %s", cfg.Timeout)
	}
}

func TestConfigFromStoredClusterCheckedRejectsMissingVersion(t *testing.T) {
	if _, err := ConfigFromStoredClusterChecked(storage.Cluster{ID: "legacy"}, time.Second); err == nil {
		t.Fatal("stored cluster without Kafka version was accepted")
	}
}
