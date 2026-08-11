package grpcapi

import (
	"context"
	"encoding/base64"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/RootShell-coder/kafka-menu/internal/kafka"
)

type MetadataService struct {
	clusters ClusterService
	kafka    KafkaReader
}

type MetadataServiceOptions struct {
	Clusters ClusterService
	Kafka    KafkaReader
}

func NewMetadataService(options MetadataServiceOptions) MetadataService {
	return MetadataService{
		clusters: options.Clusters,
		kafka:    options.Kafka,
	}
}

func (s MetadataService) GetOverview(ctx context.Context, request GetOverviewRequest) (Overview, error) {
	if s.kafka == nil {
		return Overview{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return Overview{}, err
	}
	info, err := s.kafka.TestConnection(ctx, cluster)
	if err != nil {
		return Overview{}, fmt.Errorf("get overview: %w", err)
	}
	return overviewFromKafka(cluster, info), nil
}

func (s MetadataService) ListTopics(ctx context.Context, request ListTopicsRequest) (ListTopicsResponse, error) {
	if s.kafka == nil {
		return ListTopicsResponse{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListTopicsResponse{}, err
	}
	topics, err := s.kafka.ListTopics(ctx, cluster)
	if err != nil {
		return ListTopicsResponse{}, fmt.Errorf("list topics: %w", err)
	}
	offset, err := brokerStoragePageOffset(request.Page.PageToken)
	if err != nil {
		return ListTopicsResponse{}, err
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.TopicSummary, 0, len(topics))
	for _, topic := range topics {
		if filter == "" || strings.Contains(strings.ToLower(strings.Join([]string{topic.Name, topic.Configs["cleanup.policy"], topic.Configs["retention.ms"]}, "\x00")), filter) {
			filtered = append(filtered, topic)
		}
	}
	sortField, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"name": {}, "partitions": {}, "replication": {}, "internal": {}, "cleanup": {}, "retention": {}}, "name")
	if err != nil {
		return ListTopicsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch sortField {
		case "partitions":
			comparison = filtered[i].PartitionCount - filtered[j].PartitionCount
		case "replication":
			comparison = filtered[i].ReplicationFactor - filtered[j].ReplicationFactor
		case "internal":
			if filtered[i].Internal != filtered[j].Internal {
				if filtered[i].Internal {
					comparison = 1
				} else {
					comparison = -1
				}
			}
		case "cleanup":
			comparison = strings.Compare(filtered[i].Configs["cleanup.policy"], filtered[j].Configs["cleanup.policy"])
		case "retention":
			comparison = strings.Compare(filtered[i].Configs["retention.ms"], filtered[j].Configs["retention.ms"])
		default:
			comparison = strings.Compare(filtered[i].Name, filtered[j].Name)
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	total := len(filtered)
	limit := pageSize(request.Page, 100, 500)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	topics = filtered[offset:end]
	page := PageResponse{TotalSize: int64(total)}
	if end < total {
		page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
	}
	return ListTopicsResponse{
		Topics:          topicsFromKafka(topics),
		Page:            page,
		SnapshotVersion: snapshotVersion(),
	}, nil
}

func (s MetadataService) GetClusterFeatures(ctx context.Context, request GetClusterFeaturesRequest) (ClusterFeatureSnapshot, error) {
	if s.kafka == nil {
		return ClusterFeatureSnapshot{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ClusterFeatureSnapshot{}, err
	}
	features, err := s.kafka.GetClusterFeatureSnapshot(ctx, cluster)
	if err != nil {
		return ClusterFeatureSnapshot{}, fmt.Errorf("get cluster features: %w", err)
	}
	versions, err := s.kafka.ListAPIVersions(ctx, cluster)
	if err != nil {
		return ClusterFeatureSnapshot{}, fmt.Errorf("list Kafka API versions: %w", err)
	}
	response := ClusterFeatureSnapshot{BrokerCount: int32(features.BrokerCount)}
	for _, feature := range features.Features {
		response.Features = append(response.Features, ClusterFeature{Name: string(feature.Name), Supported: feature.Supported, APIKey: int32(feature.APIKey), APIName: feature.APIName, MinimumAPIVersion: int32(feature.MinimumAPIVersion), SupportedBrokers: int32(feature.SupportedBrokers), TotalBrokers: int32(feature.TotalBrokers), Reason: feature.Reason, MinimumKafkaVersion: feature.MinimumKafkaVersion, ConfiguredKafkaVersion: feature.ConfiguredKafkaVersion})
	}
	for _, version := range versions {
		response.APIVersions = append(response.APIVersions, KafkaAPIVersion{BrokerID: version.BrokerID, APIKey: int32(version.APIKey), APIName: version.APIName, MinVersion: int32(version.MinVersion), MaxVersion: int32(version.MaxVersion)})
	}
	return response, nil
}

func (s MetadataService) GetClusterFeatureLevels(ctx context.Context, request GetClusterFeaturesRequest) (ClusterFeatureLevels, error) {
	if s.kafka == nil {
		return ClusterFeatureLevels{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ClusterFeatureLevels{}, err
	}
	levels, err := s.kafka.ListClusterFeatureLevels(ctx, cluster)
	if err != nil {
		return ClusterFeatureLevels{}, fmt.Errorf("list cluster feature levels: %w", err)
	}
	response := ClusterFeatureLevels{Epoch: levels.Epoch, Features: make([]ClusterFeatureLevel, 0, len(levels.Features))}
	for _, feature := range levels.Features {
		response.Features = append(response.Features, ClusterFeatureLevel{Name: feature.Name, SupportedMin: int32(feature.SupportedMin), SupportedMax: int32(feature.SupportedMax), FinalizedMin: int32(feature.FinalizedMin), FinalizedMax: int32(feature.FinalizedMax), Finalized: feature.Finalized, BrokerCount: int32(feature.BrokerCount)})
	}
	return response, nil
}

func (s MetadataService) GetConsumerGroup(ctx context.Context, request GetConsumerGroupRequest) (ConsumerGroupDetail, error) {
	if s.kafka == nil {
		return ConsumerGroupDetail{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ConsumerGroupDetail{}, err
	}
	detail, err := s.kafka.DescribeConsumerGroup(ctx, cluster, strings.TrimSpace(request.GroupID))
	if err != nil {
		return ConsumerGroupDetail{}, fmt.Errorf("describe consumer group: %w", err)
	}
	response := ConsumerGroupDetail{GroupID: detail.GroupID, State: detail.State, ProtocolType: detail.ProtocolType, Protocol: detail.Protocol, MemberCount: int32(detail.ConsumerGroupSummary.Members), CoordinatorID: detail.CoordinatorID, CoordinatorAddress: detail.CoordinatorAddress, MembersTruncated: detail.MembersTruncated}
	for _, member := range detail.Members {
		row := ConsumerGroupMember{MemberID: member.MemberID, GroupInstanceID: member.GroupInstanceID, ClientID: member.ClientID, ClientHost: member.ClientHost}
		for _, assignment := range member.Assignments {
			row.Assignments = append(row.Assignments, ConsumerGroupAssignment{Topic: assignment.Topic, Partitions: assignment.Partitions})
		}
		response.Members = append(response.Members, row)
	}
	return response, nil
}

func (s MetadataService) ListConsumerGroups(ctx context.Context, request ListConsumerGroupsRequest) (ListConsumerGroupsResponse, error) {
	if s.kafka == nil {
		return ListConsumerGroupsResponse{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListConsumerGroupsResponse{}, err
	}
	offset, err := brokerStoragePageOffset(request.Page.PageToken)
	if err != nil {
		return ListConsumerGroupsResponse{}, err
	}
	groups, err := s.kafka.ListConsumerGroups(ctx, cluster)
	if err != nil {
		return ListConsumerGroupsResponse{}, fmt.Errorf("list consumer groups: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.ConsumerGroupSummary, 0, len(groups))
	for _, group := range groups {
		if filter == "" || strings.Contains(strings.ToLower(strings.Join([]string{group.GroupID, group.State, group.ProtocolType, group.Protocol}, "\x00")), filter) {
			filtered = append(filtered, group)
		}
	}
	sortField, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"group": {}, "state": {}, "protocol": {}, "members": {}}, "group")
	if err != nil {
		return ListConsumerGroupsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch sortField {
		case "state":
			comparison = strings.Compare(filtered[i].State, filtered[j].State)
		case "protocol":
			comparison = strings.Compare(filtered[i].Protocol, filtered[j].Protocol)
		case "members":
			comparison = int(filtered[i].Members - filtered[j].Members)
		default:
			comparison = strings.Compare(filtered[i].GroupID, filtered[j].GroupID)
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	total := len(filtered)
	limit := pageSize(request.Page, 100, 500)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	response := ListConsumerGroupsResponse{Groups: make([]ConsumerGroupSummary, 0, end-offset), Page: PageResponse{TotalSize: int64(total)}}
	pageGroups := filtered[offset:end]
	for _, group := range pageGroups {
		response.Groups = append(response.Groups, ConsumerGroupSummary{GroupID: group.GroupID, State: group.State, ProtocolType: group.ProtocolType, Protocol: group.Protocol, Members: int32(group.Members)})
	}
	if len(pageGroups) > 0 {
		lagSummaries, lagErr := s.consumerGroupLagSummaries(ctx, cluster, pageGroups)
		if lagErr != nil {
			response.LagError = "Consumer group lag is temporarily unavailable"
		} else {
			for index := range response.Groups {
				summary := lagSummaries[response.Groups[index].GroupID]
				response.Groups[index].LagAvailable = summary.Available
				response.Groups[index].OffsetCount = int32(summary.OffsetCount)
				response.Groups[index].TotalLag = summary.TotalLag
			}
		}
	}
	if end < total {
		response.Page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(end)))
	}
	return response, nil
}

func (s MetadataService) consumerGroupLagSummaries(ctx context.Context, cluster kafka.ClusterConfig, groups []kafka.ConsumerGroupSummary) (map[string]kafka.ConsumerGroupLagSummary, error) {
	result := make(map[string]kafka.ConsumerGroupLagSummary, len(groups))
	for start := 0; start < len(groups); start += 100 {
		end := start + 100
		if end > len(groups) {
			end = len(groups)
		}
		ids := make([]string, 0, end-start)
		for _, group := range groups[start:end] {
			ids = append(ids, group.GroupID)
		}
		offsets, err := s.kafka.ListConsumerGroupOffsetsBatch(ctx, cluster, ids)
		if err != nil {
			return nil, err
		}
		for group, summary := range kafka.SummarizeConsumerGroupOffsets(ids, offsets) {
			result[group] = summary
		}
	}
	return result, nil
}

func (s MetadataService) ListConsumerGroupOffsets(ctx context.Context, request ListConsumerGroupOffsetsRequest) (ListConsumerGroupOffsetsResponse, error) {
	if s.kafka == nil {
		return ListConsumerGroupOffsetsResponse{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListConsumerGroupOffsetsResponse{}, err
	}
	offsets, err := s.kafka.ListConsumerGroupOffsets(ctx, cluster, strings.TrimSpace(request.GroupID))
	if err != nil {
		return ListConsumerGroupOffsetsResponse{}, fmt.Errorf("list consumer group offsets: %w", err)
	}
	filter := strings.ToLower(strings.TrimSpace(request.Page.Filter))
	filtered := make([]kafka.GroupOffsetSummary, 0, len(offsets))
	for _, offset := range offsets {
		if filter == "" || strings.Contains(strings.ToLower(offset.Topic), filter) {
			filtered = append(filtered, offset)
		}
	}
	field, desc, err := grpcListSort(request.Page.Sort, map[string]struct{}{"topic": {}, "partition": {}, "current": {}, "lag": {}}, "topic")
	if err != nil {
		return ListConsumerGroupOffsetsResponse{}, err
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		comparison := 0
		switch field {
		case "partition":
			comparison = int(filtered[i].Partition - filtered[j].Partition)
		case "current":
			if filtered[i].Current < filtered[j].Current {
				comparison = -1
			} else if filtered[i].Current > filtered[j].Current {
				comparison = 1
			}
		case "lag":
			if filtered[i].Lag < filtered[j].Lag {
				comparison = -1
			} else if filtered[i].Lag > filtered[j].Lag {
				comparison = 1
			}
		default:
			comparison = strings.Compare(filtered[i].Topic, filtered[j].Topic)
			if comparison == 0 {
				comparison = int(filtered[i].Partition - filtered[j].Partition)
			}
		}
		if desc {
			return comparison > 0
		}
		return comparison < 0
	})
	start, end, page, err := pageWindow(request.Page, len(filtered), 100, 500)
	if err != nil {
		return ListConsumerGroupOffsetsResponse{}, err
	}
	response := ListConsumerGroupOffsetsResponse{Offsets: make([]ConsumerGroupOffset, 0, end-start), Page: page}
	for _, offset := range filtered[start:end] {
		response.Offsets = append(response.Offsets, ConsumerGroupOffset{GroupID: offset.GroupID, Topic: offset.Topic, Partition: offset.Partition, Current: offset.Current, LogEnd: offset.LogEnd, Lag: offset.Lag, Metadata: offset.Metadata, ErrorMessage: offset.ErrorMessage})
	}
	return response, nil
}

func grpcListSort(value string, allowed map[string]struct{}, fallback string) (string, bool, error) {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return fallback, false, nil
	}
	parts := strings.Fields(value)
	if len(parts) > 2 {
		return "", false, fmt.Errorf("sort must contain a field and optional asc or desc order")
	}
	if _, ok := allowed[parts[0]]; !ok {
		return "", false, fmt.Errorf("sort field %q is not supported", parts[0])
	}
	desc := len(parts) == 2 && parts[1] == "desc"
	if len(parts) == 2 && parts[1] != "asc" && parts[1] != "desc" {
		return "", false, fmt.Errorf("sort order must be asc or desc")
	}
	return parts[0], desc, nil
}

func (s MetadataService) ListBrokerStorage(ctx context.Context, request ListBrokerStorageRequest) (ListBrokerStorageResponse, error) {
	if s.kafka == nil {
		return ListBrokerStorageResponse{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListBrokerStorageResponse{}, err
	}
	offset, err := brokerStoragePageOffset(request.Page.PageToken)
	if err != nil {
		return ListBrokerStorageResponse{}, err
	}
	limit := pageSize(request.Page, 100, 1000)
	page, err := s.kafka.ListBrokerLogDirectories(ctx, cluster, kafka.ListBrokerLogDirectoriesRequest{BrokerIDs: request.BrokerIDs, Offset: offset, Limit: limit})
	if err != nil {
		return ListBrokerStorageResponse{}, fmt.Errorf("list broker storage: %w", err)
	}
	response := ListBrokerStorageResponse{Page: PageResponse{TotalSize: int64(page.Total)}}
	for _, replica := range page.Replicas {
		response.Replicas = append(response.Replicas, BrokerStorageReplica{BrokerID: replica.BrokerID, Path: replica.Path, Topic: replica.Topic, Partition: replica.Partition, SizeBytes: replica.SizeBytes, OffsetLag: replica.OffsetLag, Temporary: replica.Temporary, TotalBytes: replica.TotalBytes, UsableBytes: replica.UsableBytes})
	}
	if page.NextOffset > 0 {
		response.Page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(page.NextOffset)))
	}
	return response, nil
}

func (s MetadataService) ListBrokerConfigs(ctx context.Context, request ListBrokerConfigsRequest) (ListBrokerConfigsResponse, error) {
	if s.kafka == nil {
		return ListBrokerConfigsResponse{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return ListBrokerConfigsResponse{}, err
	}
	offset, err := brokerStoragePageOffset(request.Page.PageToken)
	if err != nil {
		return ListBrokerConfigsResponse{}, fmt.Errorf("invalid broker config page token")
	}
	page, err := s.kafka.ListBrokerConfigPage(ctx, cluster, kafka.ListBrokerConfigsRequest{BrokerIDs: request.BrokerIDs, Filter: request.Page.Filter, Offset: offset, Limit: pageSize(request.Page, 100, 1000)})
	if err != nil {
		return ListBrokerConfigsResponse{}, fmt.Errorf("list broker configs: %w", err)
	}
	response := ListBrokerConfigsResponse{Page: PageResponse{TotalSize: int64(page.Total)}}
	for _, config := range page.Configs {
		row := BrokerConfig{BrokerID: config.BrokerID, Name: config.Name, Source: config.Source, ReadOnly: config.ReadOnly, Default: config.Default, Sensitive: config.Sensitive, Type: int32(config.Type), Documentation: config.Documentation}
		if !config.Sensitive {
			row.Value = config.Value
		}
		for _, synonym := range config.Synonyms {
			item := BrokerConfigSynonym{Name: synonym.Name, Source: synonym.Source}
			if !config.Sensitive {
				item.Value = synonym.Value
			}
			row.Synonyms = append(row.Synonyms, item)
		}
		response.Configs = append(response.Configs, row)
	}
	if page.NextOffset > 0 {
		response.Page.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(strconv.Itoa(page.NextOffset)))
	}
	return response, nil
}

func brokerStoragePageOffset(token string) (int, error) {
	if strings.TrimSpace(token) == "" {
		return 0, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, fmt.Errorf("invalid broker storage page token")
	}
	offset, err := strconv.Atoi(string(decoded))
	if err != nil || offset < 0 {
		return 0, fmt.Errorf("invalid broker storage page token")
	}
	return offset, nil
}

func (s MetadataService) WatchMetadataSnapshot(ctx context.Context, request WatchMetadataRequest) (MetadataSnapshot, error) {
	if s.kafka == nil {
		return MetadataSnapshot{}, fmt.Errorf("kafka service is not configured")
	}
	cluster, _, err := s.clusters.resolveCluster(ctx, request.Cluster)
	if err != nil {
		return MetadataSnapshot{}, err
	}
	info, err := s.kafka.TestConnection(ctx, cluster)
	if err != nil {
		return MetadataSnapshot{}, fmt.Errorf("watch metadata overview: %w", err)
	}
	topics, err := s.kafka.ListTopics(ctx, cluster)
	if err != nil {
		return MetadataSnapshot{}, fmt.Errorf("watch metadata topics: %w", err)
	}
	return MetadataSnapshot{
		SnapshotVersion:  fmt.Sprintf("%d", time.Now().UTC().UnixNano()),
		ChangedResources: changedResources(request.Resources),
		Overview:         overviewFromKafka(cluster, info),
		Topics:           topicsFromKafka(topics),
	}, nil
}

func changedResources(resources []string) []string {
	if len(resources) == 0 {
		return []string{"overview", "topics"}
	}
	changed := make([]string, 0, len(resources))
	for _, resource := range resources {
		if resource != "" {
			changed = append(changed, resource)
		}
	}
	if len(changed) == 0 {
		return []string{"overview", "topics"}
	}
	return changed
}
