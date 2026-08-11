package storage

import (
	"fmt"
	"net"
	"strings"
	"time"
)

func validateCluster(cluster Cluster) error {
	if cluster.ID == "" {
		return fmt.Errorf("cluster id is required")
	}
	if cluster.Name == "" {
		return fmt.Errorf("cluster name is required")
	}
	if cluster.BootstrapServers == "" {
		return fmt.Errorf("cluster bootstrap servers are required")
	}
	version := strings.TrimSpace(cluster.KafkaVersion)
	if version == "" || strings.EqualFold(version, "auto") || strings.EqualFold(version, "default") {
		return fmt.Errorf("cluster Kafka version is required")
	}
	switch cluster.TLSMinVersion {
	case "", "1.2", "1.3":
	default:
		return fmt.Errorf("cluster TLS minimum version must be 1.2 or 1.3")
	}
	serverName := strings.TrimSpace(cluster.TLSServerName)
	ipValue := strings.TrimPrefix(strings.TrimSuffix(serverName, "]"), "[")
	if strings.ContainsAny(serverName, " /\\\t\r\n") || strings.Contains(serverName, ":") && net.ParseIP(ipValue) == nil {
		return fmt.Errorf("cluster TLS server name must not contain scheme or port")
	}
	if net.ParseIP(ipValue) != nil && serverName != ipValue {
		return fmt.Errorf("cluster TLS server IP must not use URL brackets")
	}
	if len(cluster.ClientID) > 255 || strings.IndexFunc(cluster.ClientID, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-')
	}) >= 0 {
		return fmt.Errorf("cluster client ID is invalid")
	}
	if len(cluster.RackID) > 255 || strings.IndexFunc(cluster.RackID, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
		return fmt.Errorf("cluster rack ID is invalid")
	}
	if cluster.MetadataRefresh != 0 && (cluster.MetadataRefresh < 10*time.Second || cluster.MetadataRefresh > 24*time.Hour) {
		return fmt.Errorf("cluster metadata refresh is out of range")
	}
	if cluster.MetadataRetryMax != 0 && (cluster.MetadataRetryMax < 1 || cluster.MetadataRetryMax > 20) {
		return fmt.Errorf("cluster metadata retry max is out of range")
	}
	if cluster.MetadataBackoff != 0 && (cluster.MetadataBackoff < 10*time.Millisecond || cluster.MetadataBackoff > time.Minute) {
		return fmt.Errorf("cluster metadata backoff is out of range")
	}
	for _, value := range []time.Duration{cluster.DialTimeout, cluster.ReadTimeout, cluster.WriteTimeout} {
		if value != 0 && (value < 100*time.Millisecond || value > 2*time.Minute) {
			return fmt.Errorf("cluster network timeout is out of range")
		}
	}
	return validateClusterProducePolicy(cluster)
}

func validateClusterProducePolicy(cluster Cluster) error {
	if cluster.ProduceRequiredAcks != "" && cluster.ProduceRequiredAcks != "all" && cluster.ProduceRequiredAcks != "local" {
		return fmt.Errorf("cluster produce acknowledgements are invalid")
	}
	if cluster.ProduceIdempotence != "" && cluster.ProduceIdempotence != "enabled" && cluster.ProduceIdempotence != "disabled" {
		return fmt.Errorf("cluster produce idempotence is invalid")
	}
	if cluster.ProduceIdempotence != "disabled" && cluster.ProduceRequiredAcks == "local" {
		return fmt.Errorf("cluster idempotent produce requires all acknowledgements")
	}
	if cluster.ProduceRetryMax != 0 && (cluster.ProduceRetryMax < 1 || cluster.ProduceRetryMax > 20) {
		return fmt.Errorf("cluster produce retry max is out of range")
	}
	if cluster.ProduceRetryBackoff != 0 && (cluster.ProduceRetryBackoff < 10*time.Millisecond || cluster.ProduceRetryBackoff > time.Minute) {
		return fmt.Errorf("cluster produce retry backoff is out of range")
	}
	if value := cluster.ProduceCompression; value != "" && value != "none" && value != "gzip" && value != "snappy" && value != "lz4" && value != "zstd" {
		return fmt.Errorf("cluster produce compression is invalid")
	}
	if value := cluster.ProducePartitioner; value != "" && value != "hash" && value != "random" && value != "manual" {
		return fmt.Errorf("cluster produce partitioner is invalid")
	}
	if cluster.ProduceMaxRecordBytes != 0 && (cluster.ProduceMaxRecordBytes < 1024 || cluster.ProduceMaxRecordBytes > 10*1024*1024) {
		return fmt.Errorf("cluster produce record limit is out of range")
	}
	if cluster.ProduceMaxRequestBytes != 0 && (cluster.ProduceMaxRequestBytes < 1024 || cluster.ProduceMaxRequestBytes > 100*1024*1024) {
		return fmt.Errorf("cluster produce request limit is out of range")
	}
	if cluster.ProduceMaxRecordBytes > 0 && cluster.ProduceMaxRequestBytes > 0 && cluster.ProduceMaxRequestBytes < cluster.ProduceMaxRecordBytes {
		return fmt.Errorf("cluster produce request limit must not be smaller than record limit")
	}
	return nil
}
