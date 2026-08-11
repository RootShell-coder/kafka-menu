package kafka

import (
	"fmt"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

const (
	ProduceAcksAll   = "all"
	ProduceAcksLocal = "local"

	ProduceIdempotenceEnabled  = "enabled"
	ProduceIdempotenceDisabled = "disabled"

	ProduceCompressionNone   = "none"
	ProduceCompressionGZIP   = "gzip"
	ProduceCompressionSnappy = "snappy"
	ProduceCompressionLZ4    = "lz4"
	ProduceCompressionZSTD   = "zstd"

	ProducePartitionerHash   = "hash"
	ProducePartitionerRandom = "random"
	ProducePartitionerManual = "manual"

	defaultProduceRetryMax        = 3
	defaultProduceRetryBackoff    = 100 * time.Millisecond
	defaultProduceMaxRecordBytes  = 1_000_000
	defaultProduceMaxRequestBytes = 10 * 1024 * 1024
	maximumProduceRecordBytes     = 10 * 1024 * 1024
	maximumProduceRequestBytes    = 100 * 1024 * 1024
)

type ProducePolicy struct {
	RequiredAcks    string
	Idempotence     string
	RetryMax        int
	RetryBackoff    time.Duration
	Compression     string
	Partitioner     string
	MaxRecordBytes  int
	MaxRequestBytes int
}

func (c ClusterConfig) EffectiveProducePolicy() (ProducePolicy, error) {
	policy := ProducePolicy{
		RequiredAcks:    normalizeDefault(c.ProduceRequiredAcks, ProduceAcksAll),
		Idempotence:     normalizeDefault(c.ProduceIdempotence, ProduceIdempotenceEnabled),
		RetryMax:        c.ProduceRetryMax,
		RetryBackoff:    c.ProduceRetryBackoff,
		Compression:     normalizeDefault(c.ProduceCompression, ProduceCompressionNone),
		Partitioner:     normalizeDefault(c.ProducePartitioner, ProducePartitionerHash),
		MaxRecordBytes:  c.ProduceMaxRecordBytes,
		MaxRequestBytes: c.ProduceMaxRequestBytes,
	}
	if policy.RetryMax == 0 {
		policy.RetryMax = defaultProduceRetryMax
	}
	if policy.RetryBackoff == 0 {
		policy.RetryBackoff = defaultProduceRetryBackoff
	}
	if policy.MaxRecordBytes == 0 {
		policy.MaxRecordBytes = defaultProduceMaxRecordBytes
	}
	if policy.MaxRequestBytes == 0 {
		policy.MaxRequestBytes = defaultProduceMaxRequestBytes
	}
	if err := policy.Validate(); err != nil {
		return ProducePolicy{}, err
	}
	if policy.Idempotence == ProduceIdempotenceEnabled {
		version, err := ParseKafkaVersionPolicy(c.KafkaVersion)
		if err != nil {
			return ProducePolicy{}, err
		}
		if !version.IsAtLeast(sarama.V0_11_0_0) {
			return ProducePolicy{}, fmt.Errorf("idempotent produce requires Kafka compatibility version 0.11.0.0 or newer")
		}
	}
	return policy, nil
}

func (p ProducePolicy) Validate() error {
	if p.RequiredAcks != ProduceAcksAll && p.RequiredAcks != ProduceAcksLocal {
		return fmt.Errorf("produce required acknowledgements must be all or local")
	}
	if p.Idempotence != ProduceIdempotenceEnabled && p.Idempotence != ProduceIdempotenceDisabled {
		return fmt.Errorf("produce idempotence must be enabled or disabled")
	}
	if p.Idempotence == ProduceIdempotenceEnabled && p.RequiredAcks != ProduceAcksAll {
		return fmt.Errorf("idempotent produce requires all acknowledgements")
	}
	if p.RetryMax < 1 || p.RetryMax > 20 {
		return fmt.Errorf("produce retry max must be between 1 and 20")
	}
	if p.RetryBackoff < 10*time.Millisecond || p.RetryBackoff > time.Minute {
		return fmt.Errorf("produce retry backoff must be between 10ms and 1m")
	}
	switch p.Compression {
	case ProduceCompressionNone, ProduceCompressionGZIP, ProduceCompressionSnappy, ProduceCompressionLZ4, ProduceCompressionZSTD:
	default:
		return fmt.Errorf("unsupported produce compression %q", p.Compression)
	}
	switch p.Partitioner {
	case ProducePartitionerHash, ProducePartitionerRandom, ProducePartitionerManual:
	default:
		return fmt.Errorf("unsupported produce partitioner %q", p.Partitioner)
	}
	if p.MaxRecordBytes < 1024 || p.MaxRecordBytes > maximumProduceRecordBytes {
		return fmt.Errorf("produce maximum record bytes must be between 1024 and %d", maximumProduceRecordBytes)
	}
	if p.MaxRequestBytes < p.MaxRecordBytes || p.MaxRequestBytes > maximumProduceRequestBytes {
		return fmt.Errorf("produce maximum request bytes must be at least the record limit and at most %d", maximumProduceRequestBytes)
	}
	return nil
}

func normalizeDefault(value, fallback string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" || value == "default" {
		return fallback
	}
	return value
}

func producePayloadBytes(request ProduceMessageRequest) int {
	total := len(request.Key) + len(request.Value)
	for key, value := range request.Headers {
		total += len(key) + len(value)
	}
	return total
}
