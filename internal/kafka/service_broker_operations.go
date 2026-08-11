package kafka

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

func (s Service) ListBrokerReplicaMetrics(ctx context.Context, cfg ClusterConfig, brokerIDs []int32) ([]BrokerReplicaMetrics, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	selected, err := validateBrokerIDs(brokerIDs, true)
	if err != nil {
		return nil, err
	}
	metricsConfig := cfg
	if usesDefaultKafkaVersion(cfg.KafkaVersion) {
		metricsConfig.KafkaVersion = sarama.V3_3_0_0.String()
	}
	replicas, err := executeAdmin(ctx, s, metricsConfig, func(admin AdminClient) ([]BrokerLogDirectoryReplica, error) {
		return admin.DescribeBrokerLogDirectories(selected)
	})
	if err != nil && metricsConfig.KafkaVersion != cfg.KafkaVersion {
		replicas, err = executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]BrokerLogDirectoryReplica, error) {
			return admin.DescribeBrokerLogDirectories(selected)
		})
	}
	if err != nil {
		return nil, fmt.Errorf("list Kafka broker replica metrics: %w", err)
	}
	metrics := aggregateBrokerReplicaMetrics(replicas)
	if len(selected) == 0 {
		return metrics, nil
	}
	byBroker := make(map[int32]BrokerReplicaMetrics, len(metrics))
	for _, item := range metrics {
		byBroker[item.BrokerID] = item
	}
	result := make([]BrokerReplicaMetrics, 0, len(selected))
	for _, brokerID := range selected {
		item := byBroker[brokerID]
		item.BrokerID = brokerID
		result = append(result, item)
	}
	return result, nil
}

func usesDefaultKafkaVersion(value string) bool {
	value = strings.TrimSpace(value)
	return value == "" || strings.EqualFold(value, "default") || strings.EqualFold(value, "auto")
}

func aggregateBrokerReplicaMetrics(replicas []BrokerLogDirectoryReplica) []BrokerReplicaMetrics {
	byBroker := make(map[int32]*BrokerReplicaMetrics)
	directories := make(map[int32]map[string]struct{})
	for _, replica := range replicas {
		metrics := byBroker[replica.BrokerID]
		if metrics == nil {
			metrics = &BrokerReplicaMetrics{BrokerID: replica.BrokerID}
			byBroker[replica.BrokerID] = metrics
			directories[replica.BrokerID] = make(map[string]struct{})
		}
		metrics.ReplicaCount++
		metrics.ReplicaSizeBytes += replica.SizeBytes
		if replica.OffsetLag > 0 {
			metrics.LaggingReplicaCount++
			metrics.TotalOffsetLag += replica.OffsetLag
			if replica.OffsetLag > metrics.MaxOffsetLag {
				metrics.MaxOffsetLag = replica.OffsetLag
			}
		}
		if replica.Temporary {
			metrics.FutureReplicaCount++
		}
		if _, found := directories[replica.BrokerID][replica.Path]; !found {
			directories[replica.BrokerID][replica.Path] = struct{}{}
			metrics.LogDirectoryCount++
			metrics.TotalBytes += replica.TotalBytes
			metrics.UsableBytes += replica.UsableBytes
		}
	}
	result := make([]BrokerReplicaMetrics, 0, len(byBroker))
	for _, metrics := range byBroker {
		result = append(result, *metrics)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].BrokerID < result[j].BrokerID })
	return result
}

const (
	defaultBrokerLogDirectoryLimit = 1000
	maximumBrokerLogDirectoryLimit = 10000
	maximumBrokerFanOut            = 50
)

func (s Service) ListBrokerConfigPage(ctx context.Context, cfg ClusterConfig, request ListBrokerConfigsRequest) (BrokerConfigPage, error) {
	if err := cfg.Validate(); err != nil {
		return BrokerConfigPage{}, err
	}
	if request.Limit == 0 {
		request.Limit = 100
	}
	if request.Limit < 1 || request.Limit > 1000 {
		return BrokerConfigPage{}, fmt.Errorf("broker config limit must be between 1 and 1000")
	}
	if request.Offset < 0 {
		return BrokerConfigPage{}, fmt.Errorf("broker config offset must be zero or greater")
	}
	ids, err := validateBrokerIDs(request.BrokerIDs, true)
	if err != nil {
		return BrokerConfigPage{}, err
	}
	configs, err := s.ListBrokerConfigs(ctx, cfg)
	if err != nil {
		return BrokerConfigPage{}, err
	}
	selected := make(map[int32]struct{}, len(ids))
	for _, id := range ids {
		selected[id] = struct{}{}
	}
	filter := strings.ToLower(strings.TrimSpace(request.Filter))
	filtered := make([]BrokerConfig, 0, len(configs))
	for _, config := range configs {
		if len(selected) > 0 {
			if _, ok := selected[config.BrokerID]; !ok {
				continue
			}
		}
		if filter != "" && !brokerConfigMatches(config, filter) {
			continue
		}
		filtered = append(filtered, config)
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].BrokerID != filtered[j].BrokerID {
			return filtered[i].BrokerID < filtered[j].BrokerID
		}
		return filtered[i].Name < filtered[j].Name
	})
	total := len(filtered)
	if request.Offset >= total {
		return BrokerConfigPage{Configs: []BrokerConfig{}, Total: total}, nil
	}
	end := request.Offset + request.Limit
	if end > total {
		end = total
	}
	next := 0
	if end < total {
		next = end
	}
	return BrokerConfigPage{Configs: append([]BrokerConfig(nil), filtered[request.Offset:end]...), Total: total, NextOffset: next}, nil
}

func brokerConfigMatches(config BrokerConfig, filter string) bool {
	if strings.Contains(strings.ToLower(config.Name), filter) || strings.Contains(strings.ToLower(config.Source), filter) || strings.Contains(strings.ToLower(config.Documentation), filter) {
		return true
	}
	if !config.Sensitive && strings.Contains(strings.ToLower(config.Value), filter) {
		return true
	}
	for _, synonym := range config.Synonyms {
		if strings.Contains(strings.ToLower(synonym.Name), filter) || strings.Contains(strings.ToLower(synonym.Source), filter) || !config.Sensitive && strings.Contains(strings.ToLower(synonym.Value), filter) {
			return true
		}
	}
	return false
}

func (s Service) ListBrokerLogDirectories(ctx context.Context, cfg ClusterConfig, request ListBrokerLogDirectoriesRequest) (BrokerLogDirectoryPage, error) {
	if err := cfg.Validate(); err != nil {
		return BrokerLogDirectoryPage{}, err
	}
	if request.Limit == 0 {
		request.Limit = defaultBrokerLogDirectoryLimit
	}
	if request.Limit < 1 || request.Limit > maximumBrokerLogDirectoryLimit {
		return BrokerLogDirectoryPage{}, fmt.Errorf("broker log directory limit must be between 1 and %d", maximumBrokerLogDirectoryLimit)
	}
	if request.Offset < 0 {
		return BrokerLogDirectoryPage{}, fmt.Errorf("broker log directory offset must be zero or greater")
	}
	ids, err := validateBrokerIDs(request.BrokerIDs, true)
	if err != nil {
		return BrokerLogDirectoryPage{}, err
	}
	target := OperationTarget{Type: "broker_log_directory"}
	if err := s.requireFeature(ctx, cfg, FeatureBrokerDescribeLogDirs, "broker.describe_log_directories", target); err != nil {
		return BrokerLogDirectoryPage{}, err
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]BrokerLogDirectoryReplica, error) {
		selected := ids
		if len(selected) == 0 {
			brokers, _, err := admin.DescribeCluster()
			if err != nil {
				return nil, err
			}
			selected = brokerIDsFromAdminBrokers(brokers)
			if len(selected) > maximumBrokerFanOut {
				return nil, fmt.Errorf("cluster has %d brokers; select at most %d brokers", len(selected), maximumBrokerFanOut)
			}
		}
		return admin.DescribeBrokerLogDirectories(selected)
	})
	if err != nil {
		return BrokerLogDirectoryPage{}, fmt.Errorf("list Kafka broker log directories: %w", err)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].BrokerID != result[j].BrokerID {
			return result[i].BrokerID < result[j].BrokerID
		}
		if result[i].Path != result[j].Path {
			return result[i].Path < result[j].Path
		}
		if result[i].Topic != result[j].Topic {
			return result[i].Topic < result[j].Topic
		}
		return result[i].Partition < result[j].Partition
	})
	total := len(result)
	if request.Offset >= total {
		return BrokerLogDirectoryPage{Replicas: []BrokerLogDirectoryReplica{}, Total: total}, nil
	}
	end := request.Offset + request.Limit
	if end > total {
		end = total
	}
	next := 0
	if end < total {
		next = end
	}
	return BrokerLogDirectoryPage{Replicas: append([]BrokerLogDirectoryReplica(nil), result[request.Offset:end]...), Total: total, NextOffset: next}, nil
}

func (s Service) AlterBrokerConfigs(ctx context.Context, cfg ClusterConfig, request AlterBrokerConfigsRequest) (OperationResult, error) {
	const operation = "broker.alter_config"
	ids, err := validateBrokerIDs(request.BrokerIDs, false)
	targets := brokerTargets(ids)
	if err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateBrokerConfigChanges(request.Set, request.Delete); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureBrokerAlterConfig, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (OperationResult, error) {
		configs, err := admin.ListBrokerConfigs()
		if err != nil {
			return OperationResult{}, err
		}
		if err := validateMutableBrokerConfigs(ids, request.Set, request.Delete, configs); err != nil {
			return OperationResult{}, err
		}
		results := make([]TargetResult, 0, len(ids))
		for _, brokerID := range ids {
			target := OperationTarget{Type: "broker_config", Name: fmt.Sprintf("broker:%d", brokerID)}
			err := admin.AlterBrokerConfig(brokerID, request.Set, request.Delete, request.ValidateOnly)
			if err == nil {
				status := OperationStatusSucceeded
				if request.ValidateOnly {
					status = OperationStatusPreviewed
				}
				results = append(results, TargetResult{Target: target, Status: status})
				continue
			}
			code, retriable := classifyKafkaError(err)
			opErr := &OperationError{Code: code, Operation: operation, Target: target, Retriable: retriable, Err: err}
			results = append(results, TargetResult{Target: target, Status: OperationStatusFailed, Error: opErr})
		}
		return NewOperationResult(operation, results), nil
	})
	if err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInternal, err, false, false)
	}
	if result.Status == OperationStatusFailed || result.Status == OperationStatusPartial {
		return result, &OperationError{Code: ErrorCodePartial, Operation: operation, Err: fmt.Errorf("one or more broker config mutations failed")}
	}
	return result, nil
}

func validateBrokerIDs(input []int32, allowEmpty bool) ([]int32, error) {
	if len(input) == 0 && !allowEmpty {
		return nil, fmt.Errorf("at least one broker is required")
	}
	if len(input) > maximumBrokerFanOut {
		return nil, fmt.Errorf("at most %d brokers may be selected", maximumBrokerFanOut)
	}
	seen := make(map[int32]struct{}, len(input))
	ids := append([]int32(nil), input...)
	for _, id := range ids {
		if id < 0 {
			return nil, fmt.Errorf("broker ID must be zero or greater")
		}
		if _, exists := seen[id]; exists {
			return nil, fmt.Errorf("broker %d is listed more than once", id)
		}
		seen[id] = struct{}{}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func validateBrokerConfigChanges(set map[string]string, deleteKeys []string) error {
	if len(set)+len(deleteKeys) == 0 {
		return fmt.Errorf("at least one broker config set or delete is required")
	}
	names := make(map[string]struct{}, len(set)+len(deleteKeys))
	for name := range set {
		name = strings.TrimSpace(name)
		if name == "" {
			return fmt.Errorf("broker config name is required")
		}
		names[name] = struct{}{}
	}
	for _, name := range deleteKeys {
		name = strings.TrimSpace(name)
		if name == "" {
			return fmt.Errorf("broker config delete name is required")
		}
		if _, exists := names[name]; exists {
			return fmt.Errorf("broker config %q cannot be set and deleted together", name)
		}
		names[name] = struct{}{}
	}
	return nil
}

func validateMutableBrokerConfigs(ids []int32, set map[string]string, deleteKeys []string, configs []BrokerConfig) error {
	byBroker := make(map[int32]map[string]BrokerConfig)
	for _, config := range configs {
		if byBroker[config.BrokerID] == nil {
			byBroker[config.BrokerID] = map[string]BrokerConfig{}
		}
		byBroker[config.BrokerID][config.Name] = config
	}
	names := make([]string, 0, len(set)+len(deleteKeys))
	for name := range set {
		names = append(names, name)
	}
	names = append(names, deleteKeys...)
	for _, id := range ids {
		for _, name := range names {
			config, exists := byBroker[id][name]
			if !exists {
				return fmt.Errorf("broker %d config %q was not found", id, name)
			}
			if config.Sensitive {
				return fmt.Errorf("broker %d config %q is sensitive and cannot be edited", id, name)
			}
			if config.ReadOnly {
				return fmt.Errorf("broker %d config %q is read-only", id, name)
			}
		}
	}
	return nil
}

func brokerTargets(ids []int32) []OperationTarget {
	targets := make([]OperationTarget, 0, len(ids))
	for _, id := range ids {
		targets = append(targets, OperationTarget{Type: "broker_config", Name: fmt.Sprintf("broker:%d", id)})
	}
	return targets
}
