package kafka

import (
	"fmt"
	"github.com/IBM/sarama"
	"sort"
	"strings"
)

func (a saramaAdmin) DescribeTopics(topicNames []string) ([]TopicDetail, error) {
	metadata, err := a.admin.DescribeTopics(topicNames)
	if err != nil {
		return nil, err
	}
	configsByTopic, err := a.describeTopicConfigs(topicNamesFromMetadata(metadata))
	if err != nil {
		return nil, fmt.Errorf("describe topic configs: %w", err)
	}

	result := make([]TopicDetail, 0, len(metadata))
	for _, topic := range metadata {
		partitions := make([]PartitionDetail, 0, len(topic.Partitions))
		for _, partition := range topic.Partitions {
			oldest, _ := a.client.GetOffset(topic.Name, partition.ID, sarama.OffsetOldest)
			newest, _ := a.client.GetOffset(topic.Name, partition.ID, sarama.OffsetNewest)
			partitions = append(partitions, PartitionDetail{
				ID: partition.ID, Leader: partition.Leader, LeaderEpoch: partition.LeaderEpoch,
				Replicas: append([]int32(nil), partition.Replicas...), ISR: append([]int32(nil), partition.Isr...),
				OfflineReplicas: append([]int32(nil), partition.OfflineReplicas...), Oldest: oldest, Newest: newest,
			})
		}
		configs := configsByTopic[topic.Name]
		sort.Slice(partitions, func(i, j int) bool {
			return partitions[i].ID < partitions[j].ID
		})
		result = append(result, TopicDetail{
			Name:          topic.Name,
			Internal:      topic.IsInternal,
			Partitions:    partitions,
			Configs:       topicConfigMap(configs),
			ConfigEntries: configs,
		})
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Name < result[j].Name
	})
	return result, nil
}

func (a saramaAdmin) describeTopicConfigs(topicNames []string) (map[string][]TopicConfig, error) {
	if len(topicNames) == 0 {
		return nil, nil
	}

	resources := make([]*sarama.ConfigResource, 0, len(topicNames))
	for _, topicName := range topicNames {
		resources = append(resources, &sarama.ConfigResource{
			Type: sarama.TopicResource,
			Name: topicName,
		})
	}

	results, err := a.admin.DescribeConfigs(resources, sarama.DescribeConfigsOptions{})
	if err != nil {
		return nil, err
	}

	configsByTopic := make(map[string][]TopicConfig, len(results))
	for _, result := range results {
		if result == nil {
			continue
		}
		if result.ErrorCode != sarama.ErrNoError {
			return nil, &sarama.DescribeConfigError{Err: result.ErrorCode, ErrMsg: result.ErrorMsg}
		}
		configsByTopic[result.Name] = topicConfigEntriesFromSarama(result.Configs)
	}
	return configsByTopic, nil
}

func topicNamesFromMetadata(metadata []*sarama.TopicMetadata) []string {
	names := make([]string, 0, len(metadata))
	for _, topic := range metadata {
		if topic == nil {
			continue
		}
		names = append(names, topic.Name)
	}
	return names
}

func topicConfigEntriesFromSarama(entries []sarama.ConfigEntry) []TopicConfig {
	configs := make([]TopicConfig, 0, len(entries))
	for _, entry := range entries {
		value := entry.Value
		if entry.Sensitive {
			value = "<sensitive>"
		}
		configs = append(configs, TopicConfig{
			Name:      entry.Name,
			Value:     value,
			Source:    entry.Source.String(),
			ReadOnly:  entry.ReadOnly,
			Default:   entry.Default,
			Sensitive: entry.Sensitive,
		})
	}
	sort.Slice(configs, func(i, j int) bool {
		return configs[i].Name < configs[j].Name
	})
	return configs
}

func topicConfigMap(configs []TopicConfig) map[string]string {
	result := make(map[string]string, len(configs))
	for _, config := range configs {
		result[config.Name] = config.Value
	}
	return result
}

func (a saramaAdmin) CreateTopic(request CreateTopicRequest) error {
	configs := make(map[string]*string, len(request.Configs))
	for key, value := range request.Configs {
		configValue := value
		configs[strings.TrimSpace(key)] = &configValue
	}

	return a.admin.CreateTopic(request.Name, &sarama.TopicDetail{
		NumPartitions:     request.Partitions,
		ReplicationFactor: request.ReplicationFactor,
		ConfigEntries:     configs,
	}, request.ValidateOnly)
}

func (a saramaAdmin) CreatePartitions(request CreatePartitionsRequest) error {
	return a.admin.CreatePartitions(request.Name, request.TotalPartitions, nil, request.ValidateOnly)
}

func (a saramaAdmin) DeleteTopic(request DeleteTopicRequest) error {
	return a.admin.DeleteTopic(request.Name)
}

func (a saramaAdmin) AlterTopicConfigs(request AlterTopicConfigsRequest) error {
	entries := make(map[string]sarama.IncrementalAlterConfigsEntry, len(request.Configs)+len(request.DeleteKeys))
	for key, value := range request.Configs {
		configValue := value
		entries[strings.TrimSpace(key)] = sarama.IncrementalAlterConfigsEntry{
			Operation: sarama.IncrementalAlterConfigsOperationSet,
			Value:     &configValue,
		}
	}
	for _, key := range request.DeleteKeys {
		entries[strings.TrimSpace(key)] = sarama.IncrementalAlterConfigsEntry{
			Operation: sarama.IncrementalAlterConfigsOperationDelete,
		}
	}
	return a.admin.IncrementalAlterConfig(sarama.TopicResource, request.Name, entries, request.ValidateOnly)
}

func (a saramaAdmin) DeleteRecords(request DeleteRecordsRequest) error {
	offsets := make(map[int32]int64, len(request.Partitions))
	for _, partition := range request.Partitions {
		offsets[partition.Partition] = partition.BeforeOffset
	}
	return a.admin.DeleteRecords(request.Topic, offsets)
}
