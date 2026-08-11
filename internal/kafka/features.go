package kafka

import (
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

type FeatureName string

const (
	FeatureTopicCreate              FeatureName = "topic.create"
	FeatureTopicDelete              FeatureName = "topic.delete"
	FeatureTopicCreatePartitions    FeatureName = "topic.create_partitions"
	FeatureTopicAlterConfig         FeatureName = "topic.alter_config"
	FeatureMessageProduce           FeatureName = "message.produce"
	FeatureConsumerOffsetReset      FeatureName = "consumer_group.offset_reset"
	FeatureConsumerOffsetDelete     FeatureName = "consumer_group.offset_delete"
	FeatureACLCreate                FeatureName = "acl.create"
	FeatureACLDelete                FeatureName = "acl.delete"
	FeatureQuotaAlter               FeatureName = "quota.alter"
	FeatureSCRAMAlter               FeatureName = "scram.alter"
	FeatureReassignmentList         FeatureName = "partition_reassignment.list"
	FeatureReassignmentAlter        FeatureName = "partition_reassignment.alter"
	FeatureTopicDeleteRecords       FeatureName = "topic.delete_records"
	FeatureConsumerGroupDelete      FeatureName = "consumer_group.delete"
	FeatureConsumerGroupRemove      FeatureName = "consumer_group.remove_member"
	FeatureBrokerDescribeLogDirs    FeatureName = "broker.describe_log_dirs"
	FeatureBrokerAlterConfig        FeatureName = "broker.alter_config"
	FeatureBrokerElectLeader        FeatureName = "broker.elect_leader"
	FeatureBrokerElectUncleanLeader FeatureName = "broker.elect_unclean_leader"
	FeatureClusterUpdateFeatures    FeatureName = "cluster.update_features"
)

type FeatureRequirement struct {
	Name                 FeatureName
	APIKey               int16
	APIName              string
	MinimumAPIVersion    int16
	MaximumAPIVersion    int16
	HasMaximumAPIVersion bool
	MinimumKafkaVersion  sarama.KafkaVersion
}

type ClusterFeature struct {
	Name                   FeatureName
	Supported              bool
	APIKey                 int16
	APIName                string
	MinimumAPIVersion      int16
	MinimumKafkaVersion    string
	ConfiguredKafkaVersion string
	SupportedBrokers       int
	TotalBrokers           int
	Reason                 string
}

type ClusterFeatureSnapshot struct {
	BrokerCount int
	Features    []ClusterFeature
}

var operatorFeatureRequirements = []FeatureRequirement{
	{Name: FeatureMessageProduce, APIKey: 0, APIName: "Produce", MinimumAPIVersion: 0},
	{Name: FeatureConsumerOffsetReset, APIKey: 8, APIName: "OffsetCommit", MinimumAPIVersion: 0},
	{Name: FeatureConsumerGroupRemove, APIKey: 13, APIName: "LeaveGroup", MinimumAPIVersion: 3, MinimumKafkaVersion: sarama.V2_4_0_0},
	{Name: FeatureTopicCreate, APIKey: 19, APIName: "CreateTopics", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_10_1_0},
	{Name: FeatureTopicDelete, APIKey: 20, APIName: "DeleteTopics", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_10_1_0},
	{Name: FeatureTopicDeleteRecords, APIKey: 21, APIName: "DeleteRecords", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_11_0_0},
	{Name: FeatureACLCreate, APIKey: 30, APIName: "CreateAcls", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_11_0_0},
	{Name: FeatureACLDelete, APIKey: 31, APIName: "DeleteAcls", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_11_0_0},
	{Name: FeatureBrokerDescribeLogDirs, APIKey: 35, APIName: "DescribeLogDirs", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V1_0_0_0},
	{Name: FeatureTopicCreatePartitions, APIKey: 37, APIName: "CreatePartitions", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V1_0_0_0},
	{Name: FeatureConsumerGroupDelete, APIKey: 42, APIName: "DeleteGroups", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V1_1_0_0},
	{Name: FeatureBrokerElectLeader, APIKey: 43, APIName: "ElectLeaders", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V0_10_0_0},
	{Name: FeatureBrokerElectUncleanLeader, APIKey: 43, APIName: "ElectLeaders", MinimumAPIVersion: 1, MinimumKafkaVersion: sarama.V0_11_0_0},
	{Name: FeatureTopicAlterConfig, APIKey: 44, APIName: "IncrementalAlterConfigs", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_3_0_0},
	{Name: FeatureBrokerAlterConfig, APIKey: 44, APIName: "IncrementalAlterConfigs", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_3_0_0},
	{Name: FeatureReassignmentAlter, APIKey: 45, APIName: "AlterPartitionReassignments", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_4_0_0},
	{Name: FeatureReassignmentList, APIKey: 46, APIName: "ListPartitionReassignments", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_4_0_0},
	{Name: FeatureConsumerOffsetDelete, APIKey: 47, APIName: "OffsetDelete", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_4_0_0},
	{Name: FeatureQuotaAlter, APIKey: 49, APIName: "AlterClientQuotas", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_6_0_0},
	{Name: FeatureSCRAMAlter, APIKey: 51, APIName: "AlterUserScramCredentials", MinimumAPIVersion: 0, MinimumKafkaVersion: sarama.V2_7_0_0},
	{Name: FeatureClusterUpdateFeatures, APIKey: 57, APIName: "UpdateFeatures", MinimumAPIVersion: 0, MaximumAPIVersion: 0, HasMaximumAPIVersion: true, MinimumKafkaVersion: sarama.V2_7_0_0},
}

func BuildClusterFeatureSnapshot(versions []APIVersion) ClusterFeatureSnapshot {
	return BuildClusterFeatureSnapshotWithCeiling(versions, "")
}

func BuildClusterFeatureSnapshotWithCeiling(versions []APIVersion, configuredVersion string) ClusterFeatureSnapshot {
	configuredVersion = strings.TrimSpace(configuredVersion)
	var ceiling *sarama.KafkaVersion
	if configuredVersion != "" && !strings.EqualFold(configuredVersion, "auto") && !strings.EqualFold(configuredVersion, "default") {
		if parsed, err := ParseKafkaVersionPolicy(configuredVersion); err == nil {
			ceiling = &parsed
		}
	}
	brokers := make(map[int32]struct{})
	byBroker := make(map[int32]map[int16]APIVersion)
	for _, version := range versions {
		brokers[version.BrokerID] = struct{}{}
		if byBroker[version.BrokerID] == nil {
			byBroker[version.BrokerID] = make(map[int16]APIVersion)
		}
		byBroker[version.BrokerID][version.APIKey] = version
	}

	snapshot := ClusterFeatureSnapshot{BrokerCount: len(brokers)}
	for _, requirement := range operatorFeatureRequirements {
		feature := ClusterFeature{
			Name:                   requirement.Name,
			APIKey:                 requirement.APIKey,
			APIName:                requirement.APIName,
			MinimumAPIVersion:      requirement.MinimumAPIVersion,
			MinimumKafkaVersion:    requirement.MinimumKafkaVersion.String(),
			ConfiguredKafkaVersion: configuredVersion,
			TotalBrokers:           len(brokers),
		}
		for brokerID := range brokers {
			version, ok := byBroker[brokerID][requirement.APIKey]
			if ok && version.MaxVersion >= requirement.MinimumAPIVersion && (!requirement.HasMaximumAPIVersion || version.MinVersion <= requirement.MaximumAPIVersion) {
				feature.SupportedBrokers++
			}
		}
		feature.Supported = len(brokers) > 0 && feature.SupportedBrokers == len(brokers)
		if feature.Supported && ceiling != nil && !ceiling.IsAtLeast(requirement.MinimumKafkaVersion) {
			feature.Supported = false
			feature.Reason = fmt.Sprintf("%s requires Kafka %s+, but the configured compatibility ceiling is %s", feature.Name, requirement.MinimumKafkaVersion, configuredVersion)
		}
		if !feature.Supported {
			if feature.Reason == "" {
				feature.Reason = featureUnsupportedReason(feature)
			}
		}
		snapshot.Features = append(snapshot.Features, feature)
	}
	sort.Slice(snapshot.Features, func(i, j int) bool { return snapshot.Features[i].Name < snapshot.Features[j].Name })
	return snapshot
}

func (s ClusterFeatureSnapshot) Feature(name FeatureName) (ClusterFeature, bool) {
	for _, feature := range s.Features {
		if feature.Name == name {
			return feature, true
		}
	}
	return ClusterFeature{}, false
}

func (s *ClusterFeatureSnapshot) MarkUnsupported(name FeatureName, reason string) {
	for index := range s.Features {
		if s.Features[index].Name == name {
			s.Features[index].Supported = false
			s.Features[index].Reason = strings.TrimSpace(reason)
			return
		}
	}
}

func (s ClusterFeatureSnapshot) Require(name FeatureName, operation string, target OperationTarget) error {
	feature, ok := s.Feature(name)
	if ok && feature.Supported {
		return nil
	}
	reason := "Kafka feature is not present in the operator feature catalog"
	if ok && feature.Reason != "" {
		reason = feature.Reason
	}
	return &OperationError{
		Code:      ErrorCodeUnsupportedByCluster,
		Operation: operation,
		Target:    target,
		Err:       fmt.Errorf("%s: %s", name, reason),
	}
}

func featureUnsupportedReason(feature ClusterFeature) string {
	if feature.TotalBrokers == 0 {
		return "Kafka API versions are unavailable"
	}
	return fmt.Sprintf("%s v%d+ is supported by %d of %d brokers", feature.APIName, feature.MinimumAPIVersion, feature.SupportedBrokers, feature.TotalBrokers)
}
