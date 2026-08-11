package kafka

import (
	"fmt"
	"net"

	"github.com/IBM/sarama"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

func (a saramaAdmin) DescribeCluster() ([]Broker, int32, error) {
	brokers, controllerID, err := a.admin.DescribeCluster()
	if err != nil {
		brokers = a.client.Brokers()
		if len(brokers) == 0 {
			return nil, -1, err
		}
		return brokerSummaries(brokers, -1, a.client.Config()), -1, fmt.Errorf("describe cluster metadata: %w", err)
	}
	return brokerSummaries(brokers, controllerID, a.client.Config()), controllerID, nil
}

func brokerSummaries(brokers []*sarama.Broker, controllerID int32, config *sarama.Config) []Broker {
	results := make(chan Broker, len(brokers))
	var wg sync.WaitGroup
	for _, broker := range brokers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- brokerSummary(broker, controllerID, config)
		}()
	}
	wg.Wait()
	close(results)

	summaries := make([]Broker, 0, len(brokers))
	for broker := range results {
		summaries = append(summaries, broker)
	}
	sort.Slice(summaries, func(i, j int) bool { return summaries[i].ID < summaries[j].ID })
	return summaries
}

func brokerSummary(broker *sarama.Broker, controllerID int32, config *sarama.Config) Broker {
	if broker == nil {
		return Broker{}
	}
	host, port := splitBrokerAddress(broker.Addr())
	summary := Broker{
		ID:            broker.ID(),
		Addr:          broker.Addr(),
		Host:          host,
		Port:          port,
		Rack:          broker.Rack(),
		Controller:    broker.ID() == controllerID,
		ResponseQueue: broker.ResponseSize(),
	}
	started := time.Now()
	if err := broker.Open(config); err != nil && err != sarama.ErrAlreadyConnected {
		summary.ConnectionError = fmt.Sprintf("open broker connection: %v", err)
		return summary
	}
	if _, err := broker.ApiVersions(&sarama.ApiVersionsRequest{}); err != nil {
		summary.ConnectionError = fmt.Sprintf("request broker API versions: %v", err)
		return summary
	}
	summary.Connected = true
	summary.LatencyAvailable = true
	summary.Latency = time.Since(started)
	summary.CheckedAt = time.Now().UTC()
	return summary
}

func splitBrokerAddress(addr string) (string, string) {
	host, port, err := net.SplitHostPort(addr)
	if err == nil {
		return host, port
	}
	if strings.TrimSpace(addr) == "" {
		return "", ""
	}
	return addr, ""
}

func (a saramaAdmin) ListAPIVersions() ([]APIVersion, error) {
	brokers := a.client.Brokers()
	result := make([]APIVersion, 0, len(brokers)*16)
	for _, broker := range brokers {
		if broker == nil {
			continue
		}
		if err := broker.Open(a.client.Config()); err != nil && err != sarama.ErrAlreadyConnected {
			return nil, fmt.Errorf("open broker %d for API versions: %w", broker.ID(), err)
		}
		response, err := broker.ApiVersions(&sarama.ApiVersionsRequest{})
		if err != nil {
			return nil, fmt.Errorf("list API versions for broker %d: %w", broker.ID(), err)
		}
		for _, key := range response.ApiKeys {
			result = append(result, APIVersion{
				BrokerID:   broker.ID(),
				BrokerAddr: broker.Addr(),
				APIKey:     key.ApiKey,
				APIName:    kafkaAPIKeyName(key.ApiKey),
				MinVersion: key.MinVersion,
				MaxVersion: key.MaxVersion,
			})
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].BrokerID == result[j].BrokerID {
			return result[i].APIKey < result[j].APIKey
		}
		return result[i].BrokerID < result[j].BrokerID
	})
	return result, nil
}

func (a saramaAdmin) ProbeClusterCapabilities() (ClusterCompatibilitySnapshot, error) {
	brokers := a.client.Brokers()
	profiles := make([]BrokerCapabilityProfile, 0, len(brokers))
	for _, broker := range brokers {
		if broker == nil {
			continue
		}
		profile := BrokerCapabilityProfile{BrokerID: broker.ID(), BrokerAddr: broker.Addr()}
		if err := broker.Open(a.client.Config()); err != nil && err != sarama.ErrAlreadyConnected {
			profile.Error = fmt.Sprintf("open broker connection: %v", err)
			profiles = append(profiles, profile)
			continue
		}
		response, err := broker.ApiVersions(&sarama.ApiVersionsRequest{})
		if err != nil {
			profile.Error = fmt.Sprintf("request broker API versions: %v", err)
			profiles = append(profiles, profile)
			continue
		}
		for _, key := range response.ApiKeys {
			profile.APIs = append(profile.APIs, APIVersion{BrokerID: broker.ID(), BrokerAddr: broker.Addr(), APIKey: key.ApiKey, APIName: kafkaAPIKeyName(key.ApiKey), MinVersion: key.MinVersion, MaxVersion: key.MaxVersion})
		}
		sort.Slice(profile.APIs, func(i, j int) bool { return profile.APIs[i].APIKey < profile.APIs[j].APIKey })
		profiles = append(profiles, profile)
	}
	if len(profiles) == 0 {
		return ClusterCompatibilitySnapshot{}, fmt.Errorf("no brokers were discovered")
	}
	return BuildClusterCompatibilitySnapshot(profiles, a.client.Config().Version.String()), nil
}

func (a saramaAdmin) ListClusterFeatureLevels() (ClusterFeatureLevels, error) {
	brokers := a.client.Brokers()
	if len(brokers) == 0 {
		return ClusterFeatureLevels{Epoch: -1}, nil
	}
	type supportedRange struct {
		min, max int16
		brokers  int
	}
	supported := map[string]supportedRange{}
	finalized := map[string]sarama.FinalizedFeatureKey{}
	epoch := int64(-1)
	brokerCount := 0
	for _, broker := range brokers {
		if broker == nil {
			continue
		}
		if err := broker.Open(a.client.Config()); err != nil && err != sarama.ErrAlreadyConnected {
			return ClusterFeatureLevels{}, fmt.Errorf("open broker %d for feature levels: %w", broker.ID(), err)
		}
		// Version 4 is required to receive feature ranges whose minimum level is
		// zero. Older responses omit entries such as transaction.version and
		// group.version, which makes feature management incomplete.
		response, err := broker.ApiVersions(&sarama.ApiVersionsRequest{Version: 4, ClientSoftwareName: "kafkamenu", ClientSoftwareVersion: "1"})
		if err != nil {
			return ClusterFeatureLevels{}, fmt.Errorf("list feature levels for broker %d: %w", broker.ID(), err)
		}
		brokerCount++
		seen := map[string]struct{}{}
		for _, feature := range response.SupportedFeatures {
			if _, duplicate := seen[feature.Name]; duplicate {
				continue
			}
			seen[feature.Name] = struct{}{}
			rangeValue, exists := supported[feature.Name]
			if !exists {
				rangeValue = supportedRange{min: feature.MinVersion, max: feature.MaxVersion}
			} else {
				if feature.MinVersion > rangeValue.min {
					rangeValue.min = feature.MinVersion
				}
				if feature.MaxVersion < rangeValue.max {
					rangeValue.max = feature.MaxVersion
				}
			}
			rangeValue.brokers++
			supported[feature.Name] = rangeValue
		}
		if response.FinalizedFeaturesEpoch >= epoch {
			epoch = response.FinalizedFeaturesEpoch
			finalized = map[string]sarama.FinalizedFeatureKey{}
			for _, feature := range response.FinalizedFeatures {
				finalized[feature.Name] = feature
			}
		}
	}
	result := ClusterFeatureLevels{Epoch: epoch}
	for name, rangeValue := range supported {
		if rangeValue.brokers != brokerCount || rangeValue.min > rangeValue.max {
			continue
		}
		row := ClusterFeatureLevel{Name: name, SupportedMin: rangeValue.min, SupportedMax: rangeValue.max, BrokerCount: brokerCount}
		if feature, ok := finalized[name]; ok && epoch >= 0 {
			row.Finalized, row.FinalizedMin, row.FinalizedMax = true, feature.MinVersionLevel, feature.MaxVersionLevel
		}
		result.Features = append(result.Features, row)
	}
	sort.Slice(result.Features, func(i, j int) bool { return result.Features[i].Name < result.Features[j].Name })
	return result, nil
}

func (a saramaAdmin) ListPartitionReassignments() ([]PartitionReassignment, error) {
	topics, err := a.client.Topics()
	if err != nil {
		return nil, fmt.Errorf("list topics for partition reassignments: %w", err)
	}
	sort.Strings(topics)

	reassignments := make([]PartitionReassignment, 0)
	for _, topic := range topics {
		partitions, err := a.client.Partitions(topic)
		if err != nil {
			return nil, fmt.Errorf("list partitions for reassignment topic %q: %w", topic, err)
		}
		if len(partitions) == 0 {
			continue
		}

		statuses, err := a.admin.ListPartitionReassignments(topic, partitions)
		if err != nil {
			return nil, fmt.Errorf("list partition reassignments for topic %q: %w", topic, err)
		}
		for statusTopic, partitionStatuses := range statuses {
			for partition, status := range partitionStatuses {
				if status == nil {
					continue
				}
				reassignments = append(reassignments, PartitionReassignment{
					Topic:            statusTopic,
					Partition:        partition,
					Replicas:         append([]int32(nil), status.Replicas...),
					AddingReplicas:   append([]int32(nil), status.AddingReplicas...),
					RemovingReplicas: append([]int32(nil), status.RemovingReplicas...),
				})
			}
		}
	}

	sort.Slice(reassignments, func(i, j int) bool {
		if reassignments[i].Topic != reassignments[j].Topic {
			return reassignments[i].Topic < reassignments[j].Topic
		}
		return reassignments[i].Partition < reassignments[j].Partition
	})
	return reassignments, nil
}

func (a saramaAdmin) AlterPartitionReassignments(request AlterPartitionReassignmentsRequest) error {
	currentByPartition, err := a.currentTopicReplicas(request.Plan.Topic)
	if err != nil {
		return err
	}
	assignment, err := DensePartitionAssignment(request.Plan, currentByPartition)
	if err != nil {
		return err
	}
	return a.admin.AlterPartitionReassignments(request.Plan.Topic, assignment)
}

func (a saramaAdmin) CancelPartitionReassignments(request CancelPartitionReassignmentsRequest) error {
	currentByPartition, err := a.currentTopicReplicas(request.Topic)
	if err != nil {
		return err
	}
	assignment, err := DenseCancelPartitionAssignment(request, currentByPartition)
	if err != nil {
		return err
	}
	return a.admin.AlterPartitionReassignments(request.Topic, assignment)
}

func (a saramaAdmin) currentTopicReplicas(topic string) (map[int32][]int32, error) {
	details, err := a.DescribeTopics([]string{topic})
	if err != nil {
		return nil, fmt.Errorf("describe topic %q for partition reassignment: %w", topic, err)
	}
	if len(details) == 0 {
		return nil, fmt.Errorf("topic %q was not found", topic)
	}
	currentByPartition := make(map[int32][]int32, len(details[0].Partitions))
	for _, partition := range details[0].Partitions {
		currentByPartition[partition.ID] = partition.Replicas
	}
	return currentByPartition, nil
}

func (a saramaAdmin) ListBrokerConfigs() ([]BrokerConfig, error) {
	brokers, _, err := a.admin.DescribeCluster()
	if err != nil {
		return nil, fmt.Errorf("describe cluster for broker configs: %w", err)
	}

	resources := make([]*sarama.ConfigResource, 0, len(brokers))
	for _, broker := range brokers {
		if broker == nil {
			continue
		}
		resources = append(resources, &sarama.ConfigResource{
			Type: sarama.BrokerResource,
			Name: fmt.Sprintf("%d", broker.ID()),
		})
	}
	if len(resources) == 0 {
		return nil, nil
	}

	results, err := a.admin.DescribeConfigs(resources, sarama.DescribeConfigsOptions{IncludeSynonyms: true, IncludeDocumentation: true})
	if err != nil {
		return nil, err
	}

	configs := make([]BrokerConfig, 0)
	for _, result := range results {
		if result == nil {
			continue
		}
		if result.ErrorCode != sarama.ErrNoError {
			return nil, &sarama.DescribeConfigError{Err: result.ErrorCode, ErrMsg: result.ErrorMsg}
		}
		brokerID, err := parseBrokerConfigResourceName(result.Name)
		if err != nil {
			return nil, err
		}
		for _, entry := range result.Configs {
			value := entry.Value
			if entry.Sensitive {
				value = "<sensitive>"
			}
			documentation := ""
			if entry.Documentation != nil {
				documentation = *entry.Documentation
			}
			synonyms := make([]BrokerConfigSynonym, 0, len(entry.Synonyms))
			for _, synonym := range entry.Synonyms {
				if synonym == nil {
					continue
				}
				synonymValue := synonym.ConfigValue
				if entry.Sensitive {
					synonymValue = "<sensitive>"
				}
				synonyms = append(synonyms, BrokerConfigSynonym{Name: synonym.ConfigName, Value: synonymValue, Source: synonym.Source.String()})
			}
			configs = append(configs, BrokerConfig{
				BrokerID:  brokerID,
				Name:      entry.Name,
				Value:     value,
				Source:    entry.Source.String(),
				ReadOnly:  entry.ReadOnly,
				Default:   entry.Default,
				Sensitive: entry.Sensitive,
				Type:      int8(entry.Type), Documentation: documentation, Synonyms: synonyms,
			})
		}
	}
	sort.Slice(configs, func(i, j int) bool {
		if configs[i].BrokerID != configs[j].BrokerID {
			return configs[i].BrokerID < configs[j].BrokerID
		}
		return configs[i].Name < configs[j].Name
	})
	return configs, nil
}

func (a saramaAdmin) DescribeBrokerLogDirectories(brokerIDs []int32) ([]BrokerLogDirectoryReplica, error) {
	type brokerResult struct {
		brokerID    int32
		directories []sarama.DescribeLogDirsResponseDirMetadata
		err         error
	}
	brokers := make(map[int32]*sarama.Broker)
	for _, broker := range a.client.Brokers() {
		if broker != nil {
			brokers[broker.ID()] = broker
		}
	}
	results := make(chan brokerResult, len(brokerIDs))
	var wait sync.WaitGroup
	for _, brokerID := range brokerIDs {
		broker := brokers[brokerID]
		if broker == nil {
			return nil, fmt.Errorf("find broker %d for log directories: broker is absent from metadata", brokerID)
		}
		wait.Add(1)
		go func(id int32, target *sarama.Broker) {
			defer wait.Done()
			directories, err := describeBrokerLogDirectories(target, a.client.Config())
			results <- brokerResult{brokerID: id, directories: directories, err: err}
		}(brokerID, broker)
	}
	wait.Wait()
	close(results)

	replicas := make([]BrokerLogDirectoryReplica, 0)
	for result := range results {
		if result.err != nil {
			return nil, fmt.Errorf("describe broker %d log directories: %w", result.brokerID, result.err)
		}
		for _, directory := range result.directories {
			if directory.ErrorCode != sarama.ErrNoError {
				return nil, fmt.Errorf("describe broker %d log directory %q: %w", result.brokerID, directory.Path, directory.ErrorCode)
			}
			for _, topic := range directory.Topics {
				for _, partition := range topic.Partitions {
					replicas = append(replicas, BrokerLogDirectoryReplica{
						BrokerID: result.brokerID, Path: directory.Path, Topic: topic.Topic,
						Partition: partition.PartitionID, SizeBytes: partition.Size,
						OffsetLag: partition.OffsetLag, Temporary: partition.IsTemporary,
						TotalBytes: directory.TotalBytes, UsableBytes: directory.UsableBytes,
					})
				}
			}
		}
	}
	return replicas, nil
}

func describeBrokerLogDirectories(broker *sarama.Broker, config *sarama.Config) ([]sarama.DescribeLogDirsResponseDirMetadata, error) {
	if err := broker.Open(config); err != nil && err != sarama.ErrAlreadyConnected {
		return nil, fmt.Errorf("open broker connection: %w", err)
	}
	versions, err := broker.ApiVersions(&sarama.ApiVersionsRequest{})
	if err != nil {
		return nil, fmt.Errorf("request broker API versions: %w", err)
	}
	requestVersion := int16(-1)
	maximumVersion := maximumDescribeLogDirsVersion(config.Version)
	for _, api := range versions.ApiKeys {
		if api.ApiKey == 35 {
			requestVersion = min(api.MaxVersion, maximumVersion)
			break
		}
	}
	if requestVersion < 0 {
		return nil, fmt.Errorf("DescribeLogDirs API is not advertised")
	}
	response, err := broker.DescribeLogDirs(&sarama.DescribeLogDirsRequest{Version: requestVersion})
	if err != nil {
		return nil, err
	}
	if response.ErrorCode != sarama.ErrNoError {
		return nil, response.ErrorCode
	}
	return response.LogDirs, nil
}

func maximumDescribeLogDirsVersion(version sarama.KafkaVersion) int16 {
	switch {
	case version.IsAtLeast(sarama.V3_3_0_0):
		return 4
	case version.IsAtLeast(sarama.V3_2_0_0):
		return 3
	case version.IsAtLeast(sarama.V2_6_0_0):
		return 2
	case version.IsAtLeast(sarama.V2_0_0_0):
		return 1
	default:
		return 0
	}
}

func (a saramaAdmin) AlterBrokerConfig(brokerID int32, set map[string]string, deleteKeys []string, validateOnly bool) error {
	entries := make(map[string]sarama.IncrementalAlterConfigsEntry, len(set)+len(deleteKeys))
	for name, value := range set {
		valueCopy := value
		entries[name] = sarama.IncrementalAlterConfigsEntry{Operation: sarama.IncrementalAlterConfigsOperationSet, Value: &valueCopy}
	}
	for _, name := range deleteKeys {
		entries[name] = sarama.IncrementalAlterConfigsEntry{Operation: sarama.IncrementalAlterConfigsOperationDelete}
	}
	return a.admin.IncrementalAlterConfig(sarama.BrokerResource, fmt.Sprintf("%d", brokerID), entries, validateOnly)
}

func (a saramaAdmin) ElectPreferredLeaders(request ElectPreferredLeadersRequest) error {
	result, err := a.admin.ElectLeaders(sarama.PreferredElection, map[string][]int32{request.Topic: request.Partitions})
	if err != nil {
		return err
	}
	for _, partition := range request.Partitions {
		partitionResult := result[request.Topic][partition]
		if partitionResult == nil {
			return fmt.Errorf("preferred leader election returned no result for %s[%d]", request.Topic, partition)
		}
		if partitionResult.ErrorCode != sarama.ErrNoError {
			return partitionResult.ErrorCode
		}
	}
	return nil
}

func (a saramaAdmin) ElectUncleanLeaders(request ElectUncleanLeadersRequest) error {
	result, err := a.admin.ElectLeaders(sarama.UncleanElection, map[string][]int32{request.Topic: request.Partitions})
	if err != nil {
		return err
	}
	for _, partition := range request.Partitions {
		partitionResult := result[request.Topic][partition]
		if partitionResult == nil {
			return fmt.Errorf("unclean leader election returned no result for %s[%d]", request.Topic, partition)
		}
		if partitionResult.ErrorCode != sarama.ErrNoError {
			return partitionResult.ErrorCode
		}
	}
	return nil
}

func (a saramaAdmin) UpdateClusterFeatures(updates []ClusterFeatureUpdate) ([]ClusterFeatureUpdateResult, error) {
	if a.featureTransport == nil {
		return nil, fmt.Errorf("cluster feature transport is not configured")
	}
	return a.featureTransport.Update(updates)
}

func (a saramaAdmin) ListTopics() ([]TopicSummary, error) {
	topicNames, err := a.client.Topics()
	if err != nil {
		return nil, err
	}
	sort.Strings(topicNames)

	result := make([]TopicSummary, 0, len(topicNames))
	for _, name := range topicNames {
		partitions, err := a.client.Partitions(name)
		if err != nil {
			return nil, fmt.Errorf("list partitions for topic %q: %w", name, err)
		}
		replicationFactor := 0
		if len(partitions) > 0 {
			replicas, err := a.client.Replicas(name, partitions[0])
			if err != nil {
				return nil, fmt.Errorf("list replicas for topic %q partition %d: %w", name, partitions[0], err)
			}
			replicationFactor = len(replicas)
		}

		result = append(result, TopicSummary{
			Name:              name,
			PartitionCount:    len(partitions),
			ReplicationFactor: replicationFactor,
			Internal:          false,
		})
	}
	return result, nil
}

func parseBrokerConfigResourceName(name string) (int32, error) {
	id, err := strconv.ParseInt(strings.TrimSpace(name), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("parse broker config resource name %q: %w", name, err)
	}
	return int32(id), nil
}

func kafkaAPIKeyName(key int16) string {
	switch key {
	case 0:
		return "Produce"
	case 1:
		return "Fetch"
	case 2:
		return "ListOffsets"
	case 3:
		return "Metadata"
	case 8:
		return "OffsetCommit"
	case 9:
		return "OffsetFetch"
	case 10:
		return "FindCoordinator"
	case 11:
		return "JoinGroup"
	case 12:
		return "Heartbeat"
	case 13:
		return "LeaveGroup"
	case 14:
		return "SyncGroup"
	case 15:
		return "DescribeGroups"
	case 16:
		return "ListGroups"
	case 17:
		return "SaslHandshake"
	case 18:
		return "ApiVersions"
	case 19:
		return "CreateTopics"
	case 20:
		return "DeleteTopics"
	case 21:
		return "DeleteRecords"
	case 29:
		return "DescribeAcls"
	case 30:
		return "CreateAcls"
	case 31:
		return "DeleteAcls"
	case 32:
		return "DescribeConfigs"
	case 33:
		return "AlterConfigs"
	case 35:
		return "DescribeLogDirs"
	case 37:
		return "CreatePartitions"
	case 42:
		return "DeleteGroups"
	case 43:
		return "ElectLeaders"
	case 44:
		return "IncrementalAlterConfigs"
	case 45:
		return "AlterPartitionReassignments"
	case 46:
		return "ListPartitionReassignments"
	case 47:
		return "OffsetDelete"
	case 48:
		return "DescribeClientQuotas"
	case 49:
		return "AlterClientQuotas"
	case 50:
		return "DescribeUserScramCredentials"
	case 51:
		return "AlterUserScramCredentials"
	case 57:
		return "UpdateFeatures"
	case 60:
		return "DescribeCluster"
	default:
		return fmt.Sprintf("API %d", key)
	}
}
