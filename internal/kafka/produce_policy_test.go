package kafka

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestEffectiveProducePolicyDefaults(t *testing.T) {
	policy, err := (ClusterConfig{KafkaVersion: "2.1.0"}).EffectiveProducePolicy()
	if err != nil {
		t.Fatalf("effective policy: %v", err)
	}
	if policy.RequiredAcks != ProduceAcksAll || policy.Idempotence != ProduceIdempotenceEnabled || policy.RetryMax != 3 || policy.RetryBackoff != 100*time.Millisecond {
		t.Fatalf("unexpected reliability defaults: %#v", policy)
	}
	if policy.Compression != ProduceCompressionNone || policy.Partitioner != ProducePartitionerHash || policy.MaxRecordBytes != 1_000_000 || policy.MaxRequestBytes != 10*1024*1024 {
		t.Fatalf("unexpected payload defaults: %#v", policy)
	}
}

func TestEffectiveProducePolicyRejectsUnsafeCombinations(t *testing.T) {
	tests := []struct {
		name string
		cfg  ClusterConfig
		want string
	}{
		{name: "idempotence with local acks", cfg: ClusterConfig{ProduceRequiredAcks: "local"}, want: "requires all acknowledgements"},
		{name: "old Kafka", cfg: ClusterConfig{KafkaVersion: "0.10.2.0"}, want: "requires Kafka compatibility"},
		{name: "record over request", cfg: ClusterConfig{ProduceMaxRecordBytes: 2048, ProduceMaxRequestBytes: 1024}, want: "at least the record limit"},
		{name: "unknown compression", cfg: ClusterConfig{ProduceCompression: "brotli"}, want: "unsupported produce compression"},
		{name: "unknown partitioner", cfg: ClusterConfig{ProducePartitioner: "round-robin"}, want: "unsupported produce partitioner"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.cfg.EffectiveProducePolicy()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error=%v, want substring %q", err, test.want)
			}
		})
	}
}

func TestConfigureProducerMapsPolicy(t *testing.T) {
	cfg := ClusterConfig{
		KafkaVersion: "3.6.0", ProduceRequiredAcks: ProduceAcksAll, ProduceIdempotence: ProduceIdempotenceEnabled,
		ProduceRetryMax: 7, ProduceRetryBackoff: 250 * time.Millisecond, ProduceCompression: ProduceCompressionZSTD,
		ProducePartitioner: ProducePartitionerRandom, ProduceMaxRecordBytes: 2_000_000, ProduceMaxRequestBytes: 4_000_000,
	}
	saramaConfig := sarama.NewConfig()
	saramaConfig.Version = sarama.V3_6_0_0
	if err := configureProducer(saramaConfig, cfg, false); err != nil {
		t.Fatalf("configure producer: %v", err)
	}
	if saramaConfig.Producer.RequiredAcks != sarama.WaitForAll || !saramaConfig.Producer.Idempotent || saramaConfig.Net.MaxOpenRequests != 1 {
		t.Fatalf("idempotent settings not applied: %#v", saramaConfig.Producer)
	}
	if saramaConfig.Producer.Retry.Max != 7 || saramaConfig.Producer.Retry.Backoff != 250*time.Millisecond || saramaConfig.Producer.Compression != sarama.CompressionZSTD || saramaConfig.Producer.MaxMessageBytes != 2_000_000 {
		t.Fatalf("producer policy not applied: %#v", saramaConfig.Producer)
	}
	partitioner := saramaConfig.Producer.Partitioner("topic")
	if !strings.Contains(fmt.Sprintf("%T", partitioner), "randomPartitioner") {
		t.Fatalf("partitioner=%T, want random", partitioner)
	}
	if err := saramaConfig.Validate(); err != nil {
		t.Fatalf("Sarama rejected mapped policy: %v", err)
	}
}

func TestConfigureProducerExplicitPartitionUsesManual(t *testing.T) {
	saramaConfig := sarama.NewConfig()
	if err := configureProducer(saramaConfig, ClusterConfig{}, true); err != nil {
		t.Fatalf("configure producer: %v", err)
	}
	partitioner := saramaConfig.Producer.Partitioner("topic")
	if !strings.Contains(fmt.Sprintf("%T", partitioner), "manualPartitioner") {
		t.Fatalf("partitioner=%T, want manual", partitioner)
	}
}
