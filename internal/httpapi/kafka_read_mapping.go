package httpapi

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

func brokerRows(brokers []kafka.Broker, metrics []kafka.BrokerReplicaMetrics) []BrokerRow {
	metricsByBroker := make(map[int32]kafka.BrokerReplicaMetrics, len(metrics))
	for _, item := range metrics {
		metricsByBroker[item.BrokerID] = item
	}
	rows := make([]BrokerRow, 0, len(brokers))
	for _, broker := range brokers {
		item, hasMetrics := metricsByBroker[broker.ID]
		metricsAvailable := hasMetrics && (item.MetricsAvailable || !item.LeadershipAvailable)
		checkedAt := ""
		if !broker.CheckedAt.IsZero() {
			checkedAt = broker.CheckedAt.UTC().Format(time.RFC3339Nano)
		}
		metricsCheckedAt := ""
		if !item.CheckedAt.IsZero() {
			metricsCheckedAt = item.CheckedAt.UTC().Format(time.RFC3339Nano)
		}
		leadershipCheckedAt := ""
		if !item.LeadershipCheckedAt.IsZero() {
			leadershipCheckedAt = item.LeadershipCheckedAt.UTC().Format(time.RFC3339Nano)
		}
		rows = append(rows, BrokerRow{
			ID:                  broker.ID,
			Addr:                broker.Addr,
			Host:                broker.Host,
			Port:                broker.Port,
			Rack:                broker.Rack,
			Controller:          broker.Controller,
			Connected:           broker.Connected,
			StatusStale:         broker.StatusStale,
			LatencyAvailable:    broker.LatencyAvailable,
			LatencyMilliseconds: broker.Latency.Milliseconds(),
			CheckedAt:           checkedAt,
			ConnectionError:     broker.ConnectionError,
			ResponseQueue:       broker.ResponseQueue,
			MetricsAvailable:    metricsAvailable, LogDirectoryCount: item.LogDirectoryCount,
			MetricsCheckedAt: metricsCheckedAt,
			ReplicaCount:     item.ReplicaCount, LaggingReplicaCount: item.LaggingReplicaCount,
			FutureReplicaCount: item.FutureReplicaCount, TotalOffsetLag: item.TotalOffsetLag,
			MaxOffsetLag: item.MaxOffsetLag, ReplicaSizeBytes: item.ReplicaSizeBytes,
			TotalBytes: item.TotalBytes, UsableBytes: item.UsableBytes,
			LeadershipAvailable: item.LeadershipAvailable, LeaderCount: item.LeaderCount,
			PreferredLeaderCount: item.PreferredLeaderCount, LeadershipCheckedAt: leadershipCheckedAt,
		})
	}
	return rows
}

func topicDetailRow(topic kafka.TopicDetail) TopicDetailRow {
	return TopicDetailRow{
		Name:          topic.Name,
		Internal:      topic.Internal,
		Partitions:    partitionRows(topic.Partitions),
		Configs:       topic.Configs,
		ConfigEntries: topicConfigRows(topic.ConfigEntries),
	}
}

func partitionRows(partitions []kafka.PartitionDetail) []PartitionRow {
	rows := make([]PartitionRow, 0, len(partitions))
	for _, partition := range partitions {
		rows = append(rows, PartitionRow{
			ID: partition.ID, Leader: partition.Leader, LeaderEpoch: partition.LeaderEpoch,
			Replicas: append([]int32(nil), partition.Replicas...), ISR: append([]int32(nil), partition.ISR...),
			OfflineReplicas: append([]int32{}, partition.OfflineReplicas...), Oldest: partition.Oldest, Newest: partition.Newest,
		})
	}
	return rows
}

func topicConfigRows(configs []kafka.TopicConfig) []TopicConfigRow {
	rows := make([]TopicConfigRow, 0, len(configs))
	for _, config := range configs {
		value := config.Value
		if config.Sensitive {
			value = ""
		}
		rows = append(rows, TopicConfigRow{
			Name:      config.Name,
			Value:     value,
			Source:    config.Source,
			ReadOnly:  config.ReadOnly,
			Default:   config.Default,
			Sensitive: config.Sensitive,
		})
	}
	return rows
}

func consumerGroupRows(groups []kafka.ConsumerGroupSummary) []ConsumerGroupRow {
	rows := make([]ConsumerGroupRow, 0, len(groups))
	for _, group := range groups {
		rows = append(rows, ConsumerGroupRow{
			GroupID:      group.GroupID,
			State:        group.State,
			ProtocolType: group.ProtocolType,
			Protocol:     group.Protocol,
			Members:      group.Members,
		})
	}
	return rows
}

func consumerGroupDetailRow(group kafka.ConsumerGroupDetail) ConsumerGroupDetailRow {
	row := ConsumerGroupDetailRow{ConsumerGroupRow: consumerGroupRows([]kafka.ConsumerGroupSummary{group.ConsumerGroupSummary})[0], CoordinatorID: group.CoordinatorID, CoordinatorAddress: group.CoordinatorAddress, MembersTruncated: group.MembersTruncated}
	for _, member := range group.Members {
		memberRow := ConsumerGroupMemberRow{MemberID: member.MemberID, GroupInstanceID: member.GroupInstanceID, ClientID: member.ClientID, ClientHost: member.ClientHost}
		for _, assignment := range member.Assignments {
			memberRow.Assignments = append(memberRow.Assignments, ConsumerGroupAssignmentRow{Topic: assignment.Topic, Partitions: assignment.Partitions})
		}
		row.MemberDetails = append(row.MemberDetails, memberRow)
	}
	return row
}

func groupOffsetRows(offsets []kafka.GroupOffsetSummary) []GroupOffsetRow {
	rows := make([]GroupOffsetRow, 0, len(offsets))
	for _, offset := range offsets {
		rows = append(rows, GroupOffsetRow{
			GroupID:      offset.GroupID,
			Topic:        offset.Topic,
			Partition:    offset.Partition,
			Current:      offset.Current,
			LogEnd:       offset.LogEnd,
			Lag:          offset.Lag,
			Metadata:     offset.Metadata,
			ErrorMessage: offset.ErrorMessage,
		})
	}
	return rows
}

type messageDecodeMode string

const (
	messageDecodeBase64 messageDecodeMode = "base64"
	messageDecodeUTF8   messageDecodeMode = "utf8"
	messageDecodeJSON   messageDecodeMode = "json"
)

func messageRows(messages []kafka.MessageRecord, mode messageDecodeMode) []MessageRow {
	rows := make([]MessageRow, 0, len(messages))
	for _, message := range messages {
		keyPresent := message.KeyPresent || message.Key != nil
		valuePresent := message.ValuePresent || message.Value != nil
		keySize, valueSize := message.KeySize, message.ValueSize
		if keySize == 0 && len(message.Key) > 0 {
			keySize = len(message.Key)
		}
		if valueSize == 0 && len(message.Value) > 0 {
			valueSize = len(message.Value)
		}
		row := MessageRow{
			Topic: message.Topic, Partition: message.Partition, Offset: message.Offset,
			Timestamp: message.Timestamp, TimestampType: message.TimestampType, Compression: message.Compression, KeyPresent: keyPresent,
			ValuePresent: valuePresent, KeySize: keySize, ValueSize: valueSize,
			KeyBase64:   base64.StdEncoding.EncodeToString(message.Key),
			ValueBase64: base64.StdEncoding.EncodeToString(message.Value),
			Headers:     messageHeaderRows(message.Headers, mode), Truncated: message.Truncated,
		}
		row.KeyEncodingHint, row.KeySchemaID = messagePayloadMetadata(message.Key, keyPresent, message.Truncated)
		row.ValueEncodingHint, row.ValueSchemaID = messagePayloadMetadata(message.Value, valuePresent, message.Truncated)
		row.KeyText, row.KeyDecodeError = decodeMessageBytes(message.Key, mode)
		row.ValueText, row.ValueDecodeError = decodeMessageBytes(message.Value, mode)
		rows = append(rows, row)
	}
	return rows
}

func messagePayloadMetadata(value []byte, present, truncated bool) (string, *int) {
	if !present {
		return "null", nil
	}
	if len(value) == 0 {
		if truncated {
			return "unknown (truncated)", nil
		}
		return "empty", nil
	}
	if len(value) >= 5 && value[0] == 0 {
		id := int(binary.BigEndian.Uint32(value[1:5]))
		return "confluent-wire", &id
	}
	if truncated {
		return "unknown (truncated)", nil
	}
	if json.Valid(value) {
		return "json", nil
	}
	if utf8.Valid(value) {
		return "utf-8", nil
	}
	return "binary", nil
}

func messageHeaderRows(headers []kafka.MessageHeader, mode messageDecodeMode) []MessageHeaderRow {
	rows := make([]MessageHeaderRow, 0, len(headers))
	for _, header := range headers {
		valuePresent := header.ValuePresent || header.Value != nil
		valueSize := header.ValueSize
		if valueSize == 0 && len(header.Value) > 0 {
			valueSize = len(header.Value)
		}
		row := MessageHeaderRow{
			Key: header.Key, ValuePresent: valuePresent, ValueSize: valueSize,
			ValueBase64: base64.StdEncoding.EncodeToString(header.Value),
		}
		row.ValueText, row.DecodeError = decodeMessageBytes(header.Value, mode)
		rows = append(rows, row)
	}
	return rows
}

func decodeMessageBytes(value []byte, mode messageDecodeMode) (string, string) {
	if mode == messageDecodeBase64 || value == nil {
		return "", ""
	}
	if !utf8.Valid(value) {
		return "", "value is not valid UTF-8"
	}
	if mode == messageDecodeUTF8 {
		return string(value), ""
	}
	if !json.Valid(value) {
		return "", "value is not valid JSON"
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, value); err != nil {
		return "", fmt.Sprintf("compact JSON: %v", err)
	}
	return compact.String(), ""
}

func aclRows(acls []kafka.ACLBinding) []ACLRow {
	rows := make([]ACLRow, 0, len(acls))
	for _, acl := range acls {
		rows = append(rows, ACLRow{
			ResourceType:   acl.ResourceType,
			ResourceName:   acl.ResourceName,
			PatternType:    acl.PatternType,
			Principal:      acl.Principal,
			Host:           acl.Host,
			Operation:      acl.Operation,
			PermissionType: acl.PermissionType,
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		left, right := rows[i], rows[j]
		leftKey := left.ResourceType + "\x00" + left.ResourceName + "\x00" + left.PatternType + "\x00" + left.Principal + "\x00" + left.Host + "\x00" + left.Operation + "\x00" + left.PermissionType
		rightKey := right.ResourceType + "\x00" + right.ResourceName + "\x00" + right.PatternType + "\x00" + right.Principal + "\x00" + right.Host + "\x00" + right.Operation + "\x00" + right.PermissionType
		return leftKey < rightKey
	})
	return rows
}

func quotaRows(quotas []kafka.ClientQuota) []QuotaRow {
	rows := make([]QuotaRow, 0, len(quotas))
	for _, quota := range quotas {
		row := QuotaRow{Entity: quota.Entity, ConfigKey: quota.ConfigKey, Value: quota.Value, Components: make([]ClientQuotaEntityComponent, 0, len(quota.Components))}
		for _, component := range quota.Components {
			row.Components = append(row.Components, ClientQuotaEntityComponent{Type: component.Type, Match: component.Match, Name: component.Name})
		}
		rows = append(rows, row)
	}
	return rows
}

func scramRows(credentials []kafka.SCRAMCredential) []SCRAMRow {
	rows := make([]SCRAMRow, 0, len(credentials))
	for _, credential := range credentials {
		rows = append(rows, SCRAMRow{
			User:         credential.User,
			Mechanism:    credential.Mechanism,
			Iterations:   credential.Iterations,
			ErrorMessage: credential.ErrorMessage,
		})
	}
	return rows
}

func reassignmentRows(reassignments []kafka.PartitionReassignment) []ReassignmentRow {
	rows := make([]ReassignmentRow, 0, len(reassignments))
	for _, reassignment := range reassignments {
		rows = append(rows, ReassignmentRow{
			Topic:             reassignment.Topic,
			Partition:         reassignment.Partition,
			Replicas:          append([]int32{}, reassignment.Replicas...),
			AddingReplicas:    append([]int32{}, reassignment.AddingReplicas...),
			RemovingReplicas:  append([]int32{}, reassignment.RemovingReplicas...),
			ProgressAvailable: reassignment.ProgressAvailable,
			ProgressPercent:   reassignment.ProgressPercent,
			CopiedBytes:       reassignment.CopiedBytes,
			EstimatedBytes:    reassignment.EstimatedBytes,
			ProgressUpdatedAt: reassignment.ProgressUpdatedAt,
		})
	}
	return rows
}
