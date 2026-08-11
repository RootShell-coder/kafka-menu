package httpapi

import (
	"fmt"
	"strings"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func clusterSummary(cluster kafka.ClusterConfig) ClusterSummary {
	return ClusterSummary{
		ID:        cluster.ID,
		Name:      cluster.Name,
		Bootstrap: strings.Join(cluster.BootstrapServers, ","),
		ReadOnly:  cluster.ReadOnly,
		Enabled:   true,
	}
}

func fallbackMetrics(cluster kafka.ClusterConfig) []Metric {
	mode := "Read/write"
	if cluster.ReadOnly {
		mode = "Read only"
	}
	return []Metric{
		{Label: "Cluster", Value: cluster.Name, Detail: "configured"},
		{Label: "Mode", Value: mode, Detail: "Cluster policy"},
		{Label: "Controller", Value: "-", Detail: "Kafka metadata unavailable"},
		{Label: "Brokers", Value: "-", Detail: "Kafka metadata unavailable"},
		{Label: "Topics", Value: "-", Detail: "Kafka metadata unavailable"},
		{Label: "Partitions", Value: "-", Detail: "Kafka metadata unavailable"},
	}
}

func metricsFromClusterInfo(cluster kafka.ClusterConfig, info kafka.ClusterInfo) []Metric {
	overview := info.Overview()
	mode := "Read/write"
	if cluster.ReadOnly {
		mode = "Read only"
	}
	return []Metric{
		{Label: "Cluster", Value: overview.ClusterName, Detail: "enabled"},
		{Label: "Mode", Value: mode, Detail: "Cluster policy"},
		{Label: "Controller", Value: fmt.Sprintf("%d", overview.ControllerID), Detail: "Kafka metadata"},
		{Label: "Brokers", Value: fmt.Sprintf("%d", overview.BrokerCount), Detail: "Kafka metadata"},
		{Label: "Topics", Value: fmt.Sprintf("%d", overview.TopicCount), Detail: "Kafka metadata"},
		{Label: "Partitions", Value: fmt.Sprintf("%d", overview.PartitionCount), Detail: "Kafka metadata"},
	}
}

func topicRows(topics []kafka.TopicSummary) []TopicRow {
	rows := make([]TopicRow, 0, len(topics))
	for _, topic := range topics {
		rows = append(rows, TopicRow{
			Name:              topic.Name,
			Partitions:        topic.PartitionCount,
			ReplicationFactor: topic.ReplicationFactor,
			Internal:          topic.Internal || strings.HasPrefix(topic.Name, "__"),
			CleanupPolicy:     configValue(topic.Configs, "cleanup.policy", "-"),
			Retention:         configValue(topic.Configs, "retention.ms", "-"),
		})
	}
	return rows
}

func configValue(configs map[string]string, key, fallback string) string {
	if configs == nil {
		return fallback
	}
	value := strings.TrimSpace(configs[key])
	if value == "" {
		return fallback
	}
	return value
}
