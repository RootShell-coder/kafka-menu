package kafka

import (
	"crypto/tls"
	"fmt"
	"net"
	"strings"
	"time"
	"unicode"

	"github.com/IBM/sarama"
)

type ClusterConfig struct {
	ID                     string
	Name                   string
	BootstrapServers       []string
	TLSEnabled             bool
	TLSServerName          string
	TLSMinVersion          string
	SASLMechanism          string
	SecretRef              string
	TLSCARef               string
	TLSClientCertRef       string
	TLSClientKeyRef        string
	TLSRefsOverride        bool
	KafkaVersion           string
	ClientID               string
	RackID                 string
	MetadataRefresh        time.Duration
	MetadataRetryMax       int
	MetadataBackoff        time.Duration
	DialTimeout            time.Duration
	ReadTimeout            time.Duration
	WriteTimeout           time.Duration
	ProduceRequiredAcks    string
	ProduceIdempotence     string
	ProduceRetryMax        int
	ProduceRetryBackoff    time.Duration
	ProduceCompression     string
	ProducePartitioner     string
	ProduceMaxRecordBytes  int
	ProduceMaxRequestBytes int
	ReadOnly               bool
	Timeout                time.Duration
}

func (c ClusterConfig) Validate() error {
	if c.Name == "" {
		return fmt.Errorf("cluster name is required")
	}
	if len(c.BootstrapServers) == 0 {
		return fmt.Errorf("bootstrap servers are required")
	}
	for _, broker := range c.BootstrapServers {
		if strings.TrimSpace(broker) == "" {
			return fmt.Errorf("bootstrap servers contain an empty broker")
		}
	}
	mechanism, err := NormalizeSASLMechanism(c.SASLMechanism)
	if err != nil {
		return err
	}
	if mechanism != "" && strings.TrimSpace(c.SecretRef) == "" {
		return fmt.Errorf("secret reference is required for SASL mechanism %s", mechanism)
	}
	if _, err := ParseKafkaVersionPolicy(c.KafkaVersion); err != nil {
		return err
	}
	if _, err := ParseTLSMinimumVersion(c.TLSMinVersion); err != nil {
		return err
	}
	if _, err := NormalizeTLSServerName(c.TLSServerName); err != nil {
		return err
	}
	if _, err := NormalizeClientID(c.ClientID); err != nil {
		return err
	}
	if len(c.RackID) > 255 || strings.IndexFunc(c.RackID, unicode.IsControl) >= 0 {
		return fmt.Errorf("rack ID must be at most 255 characters without control characters")
	}
	if c.MetadataRefresh != 0 && (c.MetadataRefresh < 10*time.Second || c.MetadataRefresh > 24*time.Hour) {
		return fmt.Errorf("metadata refresh must be zero/default or between 10s and 24h")
	}
	if c.MetadataRetryMax != 0 && (c.MetadataRetryMax < 1 || c.MetadataRetryMax > 20) {
		return fmt.Errorf("metadata retry max must be zero/default or between 1 and 20")
	}
	if c.MetadataBackoff != 0 && (c.MetadataBackoff < 10*time.Millisecond || c.MetadataBackoff > time.Minute) {
		return fmt.Errorf("metadata retry backoff must be zero/default or between 10ms and 1m")
	}
	for name, value := range map[string]time.Duration{"dial timeout": c.DialTimeout, "read timeout": c.ReadTimeout, "write timeout": c.WriteTimeout} {
		if value != 0 && (value < 100*time.Millisecond || value > 2*time.Minute) {
			return fmt.Errorf("%s must be zero/default or between 100ms and 2m", name)
		}
	}
	if _, err := c.EffectiveProducePolicy(); err != nil {
		return err
	}
	return nil
}

func NormalizeClientID(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "kafkamenu", nil
	}
	if len(value) > 255 {
		return "", fmt.Errorf("Kafka client ID must be at most 255 characters")
	}
	for _, char := range value {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '.' || char == '_' || char == '-') {
			return "", fmt.Errorf("Kafka client ID may contain only letters, digits, dot, underscore and hyphen")
		}
	}
	return value, nil
}

func effectiveDuration(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

func NormalizeTLSServerName(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	if strings.ContainsAny(value, " /\\\t\r\n") {
		return "", fmt.Errorf("TLS server name must be a host name or IP address without scheme or port")
	}
	ipValue := strings.TrimPrefix(strings.TrimSuffix(value, "]"), "[")
	if net.ParseIP(ipValue) != nil {
		return ipValue, nil
	}
	if strings.Contains(value, ":") {
		return "", fmt.Errorf("TLS server name must be a host name or IP address without scheme or port")
	}
	return value, nil
}

func ParseTLSMinimumVersion(value string) (uint16, error) {
	normalized, err := NormalizeTLSMinimumVersion(value)
	if err != nil {
		return 0, err
	}
	switch normalized {
	case "", "1.2":
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	}
	panic("unreachable TLS minimum version")
}

func NormalizeTLSMinimumVersion(value string) (string, error) {
	switch strings.TrimSpace(value) {
	case "":
		return "", nil
	case "1.2", "TLS1.2", "TLSv1.2":
		return "1.2", nil
	case "1.3", "TLS1.3", "TLSv1.3":
		return "1.3", nil
	default:
		return "", fmt.Errorf("unsupported TLS minimum version %q; use 1.2 or 1.3", value)
	}
}

func ParseKafkaVersionPolicy(value string) (sarama.KafkaVersion, error) {
	value = strings.TrimSpace(value)
	if value == "" || strings.EqualFold(value, "default") || strings.EqualFold(value, "auto") {
		return sarama.DefaultVersion, nil
	}
	version, err := sarama.ParseKafkaVersion(value)
	if err != nil {
		return sarama.KafkaVersion{}, fmt.Errorf("invalid Kafka compatibility version %q: %w", value, err)
	}
	return version, nil
}

func SplitBootstrapServers(value string) []string {
	parts := strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || unicode.IsSpace(r)
	})
	servers := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		servers = append(servers, part)
	}
	return servers
}
