package grpcapi

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
	"github.com/RootShell-coder/kafka-menu/internal/storage"
)

func clusterFromStorage(cluster storage.Cluster) Cluster {
	return Cluster{
		ID:               cluster.ID,
		Name:             cluster.Name,
		BootstrapServers: cluster.BootstrapServers,
		KafkaVersion:     cluster.KafkaVersion,
		TLSEnabled:       cluster.TLSEnabled,
		TLSServerName:    cluster.TLSServerName,
		TLSMinVersion:    cluster.TLSMinVersion,
		SASLMechanism:    cluster.SASLMechanism,
		ClientID:         cluster.ClientID, RackID: cluster.RackID, MetadataRefreshMS: cluster.MetadataRefresh.Milliseconds(), MetadataRetryMax: int32(cluster.MetadataRetryMax), MetadataBackoffMS: cluster.MetadataBackoff.Milliseconds(), DialTimeoutMS: cluster.DialTimeout.Milliseconds(), ReadTimeoutMS: cluster.ReadTimeout.Milliseconds(), WriteTimeoutMS: cluster.WriteTimeout.Milliseconds(),
		ProduceRequiredAcks: cluster.ProduceRequiredAcks, ProduceIdempotence: cluster.ProduceIdempotence, ProduceRetryMax: int32(cluster.ProduceRetryMax), ProduceRetryBackoffMS: cluster.ProduceRetryBackoff.Milliseconds(), ProduceCompression: cluster.ProduceCompression, ProducePartitioner: cluster.ProducePartitioner, ProduceMaxRecordBytes: int32(cluster.ProduceMaxRecordBytes), ProduceMaxRequestBytes: int32(cluster.ProduceMaxRequestBytes),
		ReadOnly: cluster.ReadOnly,
		Enabled:  cluster.Enabled,
	}
}

func kafkaConfigFromStorage(cluster storage.Cluster, timeout time.Duration) kafka.ClusterConfig {
	return kafka.ConfigFromStoredCluster(cluster, timeout)
}

func overviewFromKafka(cluster kafka.ClusterConfig, info kafka.ClusterInfo) Overview {
	overview := info.Overview()
	return Overview{
		ClusterName:        overview.ClusterName,
		ControllerID:       overview.ControllerID,
		BrokerCount:        int32(overview.BrokerCount),
		TopicCount:         int32(overview.TopicCount),
		PartitionCount:     int32(overview.PartitionCount),
		ConsumerGroupCount: int32(overview.GroupCount),
		ReadOnly:           cluster.ReadOnly,
	}
}

func topicFromKafka(topic kafka.TopicSummary) Topic {
	return Topic{
		Name:              topic.Name,
		Partitions:        int32(topic.PartitionCount),
		ReplicationFactor: int32(topic.ReplicationFactor),
		Internal:          topic.Internal || strings.HasPrefix(topic.Name, "__"),
		CleanupPolicy:     configValue(topic.Configs, "cleanup.policy", "-"),
		Retention:         configValue(topic.Configs, "retention.ms", "-"),
	}
}

func topicsFromKafka(topics []kafka.TopicSummary) []Topic {
	rows := make([]Topic, 0, len(topics))
	for _, topic := range topics {
		rows = append(rows, topicFromKafka(topic))
	}
	return rows
}

func auditEventFromStorage(event storage.AuditEvent) AuditEvent {
	return AuditEvent{
		ID:                event.ID,
		Timestamp:         event.Timestamp.UTC().Format(time.RFC3339Nano),
		Principal:         auditPrincipalFromStorage(event),
		PrincipalSource:   event.PrincipalSource,
		PrincipalID:       event.PrincipalID,
		PrincipalUsername: event.PrincipalUsername,
		PrincipalEmail:    event.PrincipalEmail,
		SessionID:         event.SessionID,
		RequestID:         event.RequestID,
		RemoteAddress:     event.RemoteAddress,
		EffectiveGroupID:  event.EffectiveGroupID,
		Capability:        event.Capability,
		DecisionCode:      event.DecisionCode,
		DecisionReason:    event.DecisionReason,
		ClusterID:         event.ClusterID,
		ClusterName:       event.ClusterName,
		Operation:         event.Operation,
		TargetType:        event.TargetType,
		TargetName:        event.TargetName,
		Success:           event.Success,
		ErrorMessage:      event.ErrorMessage,
	}
}

func auditPrincipalFromStorage(event storage.AuditEvent) string {
	return event.PrincipalSource + ":" + event.PrincipalID
}

func auditEventsFromStorage(events []storage.AuditEvent) []AuditEvent {
	rows := make([]AuditEvent, 0, len(events))
	for _, event := range events {
		rows = append(rows, auditEventFromStorage(event))
	}
	return rows
}

func pageSize(request PageRequest, fallback, maxValue int) int {
	if request.PageSize <= 0 {
		return fallback
	}
	if request.PageSize > maxValue {
		return maxValue
	}
	return request.PageSize
}

func pageResponse(total int) PageResponse {
	return PageResponse{TotalSize: int64(total)}
}

func pageWindow(request PageRequest, total, fallback, maximum int) (int, int, PageResponse, error) {
	offset, err := brokerStoragePageOffset(request.PageToken)
	if err != nil {
		return 0, 0, PageResponse{}, err
	}
	if offset > total {
		offset = total
	}
	end := offset + pageSize(request, fallback, maximum)
	if end > total {
		end = total
	}
	page := PageResponse{TotalSize: int64(total)}
	if end < total {
		page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
	}
	return offset, end, page, nil
}

func snapshotVersion() string {
	return fmt.Sprintf("%d", time.Now().UTC().UnixNano())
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

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
