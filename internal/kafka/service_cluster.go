package kafka

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

func (s Service) ListBrokers(ctx context.Context, cfg ClusterConfig) ([]Broker, int32, error) {
	if err := cfg.Validate(); err != nil {
		return nil, 0, err
	}

	type result struct {
		brokers      []Broker
		controllerID int32
	}
	value, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (result, error) {
		brokers, controllerID, err := admin.DescribeCluster()
		return result{brokers: brokers, controllerID: controllerID}, err
	})
	if len(value.brokers) > 0 {
		for index := range value.brokers {
			value.brokers[index].Controller = value.brokers[index].ID == value.controllerID
		}
		s.brokerTopologyCache.set(cfg.ID, value.brokers, value.controllerID)
	}
	if err != nil {
		if len(value.brokers) == 0 {
			if cached, cachedController, ok := s.brokerTopologyCache.get(cfg.ID); ok {
				for index := range cached {
					cached[index].StatusStale = true
					cached[index].Connected = false
					cached[index].ConnectionError = "current broker status is unavailable; showing the last known topology"
				}
				return cached, cachedController, fmt.Errorf("list kafka brokers: %w", err)
			}
		}
		return value.brokers, value.controllerID, fmt.Errorf("list kafka brokers: %w", err)
	}
	return value.brokers, value.controllerID, nil
}

func (s Service) ProbeBrokers(ctx context.Context, cfg ClusterConfig, brokers []Broker) []Broker {
	result := cloneBrokers(brokers)
	prober, ok := s.factory.(BrokerProbeFactory)
	if !ok {
		return result
	}
	probeTimeout := 2 * time.Second
	probeCfg := cfg
	probeCfg.Timeout = probeTimeout
	probeCfg.DialTimeout = probeTimeout
	probeCfg.ReadTimeout = probeTimeout
	probeCfg.WriteTimeout = probeTimeout
	type probeResult struct {
		index   int
		latency time.Duration
		err     error
	}
	completed := make(chan probeResult, len(result))
	for index := range result {
		go func(index int) {
			started := time.Now()
			err := prober.ProbeBroker(probeCfg, result[index].Addr)
			completed <- probeResult{index: index, latency: time.Since(started), err: err}
		}(index)
	}
	for range result {
		select {
		case probe := <-completed:
			result[probe.index].StatusStale = false
			result[probe.index].Connected = probe.err == nil
			result[probe.index].LatencyAvailable = probe.err == nil
			result[probe.index].Latency = probe.latency
			result[probe.index].CheckedAt = time.Now().UTC()
			if probe.err == nil {
				result[probe.index].ConnectionError = ""
			} else {
				result[probe.index].ConnectionError = probe.err.Error()
			}
		case <-ctx.Done():
			return result
		}
	}
	return result
}

func (s Service) ListAPIVersions(ctx context.Context, cfg ClusterConfig) ([]APIVersion, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]APIVersion, error) {
		return admin.ListAPIVersions()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka API versions: %w", err)
	}
	return result, nil
}

func (s Service) ProbeClusterCompatibility(ctx context.Context, cfg ClusterConfig) (ClusterCompatibilitySnapshot, error) {
	if err := cfg.Validate(); err != nil {
		return ClusterCompatibilitySnapshot{}, err
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (ClusterCompatibilitySnapshot, error) {
		prober, ok := admin.(interface {
			ProbeClusterCapabilities() (ClusterCompatibilitySnapshot, error)
		})
		if !ok {
			versions, err := admin.ListAPIVersions()
			if err != nil {
				return ClusterCompatibilitySnapshot{}, err
			}
			byBroker := map[int32]BrokerCapabilityProfile{}
			for _, api := range versions {
				profile := byBroker[api.BrokerID]
				profile.BrokerID, profile.BrokerAddr = api.BrokerID, api.BrokerAddr
				profile.APIs = append(profile.APIs, api)
				byBroker[api.BrokerID] = profile
			}
			profiles := make([]BrokerCapabilityProfile, 0, len(byBroker))
			for _, profile := range byBroker {
				profiles = append(profiles, profile)
			}
			return BuildClusterCompatibilitySnapshot(profiles, cfg.KafkaVersion), nil
		}
		return prober.ProbeClusterCapabilities()
	})
	if err != nil {
		return ClusterCompatibilitySnapshot{}, fmt.Errorf("probe kafka cluster compatibility: %w", err)
	}
	result.ConfiguredKafkaVersion = cfg.KafkaVersion
	applyConfiguredCompatibility(&result, cfg.KafkaVersion)
	return result, nil
}

func (s Service) GetClusterFeatureSnapshot(ctx context.Context, cfg ClusterConfig) (ClusterFeatureSnapshot, error) {
	key := featureCacheKey(cfg)
	now := time.Now()
	if snapshot, ok := s.featureCache.get(key, now); ok {
		return snapshot, nil
	}
	versions, err := s.ListAPIVersions(ctx, cfg)
	if err != nil {
		return ClusterFeatureSnapshot{}, fmt.Errorf("get kafka cluster feature snapshot: %w", err)
	}
	snapshot := BuildClusterFeatureSnapshotWithCeiling(versions, cfg.KafkaVersion)
	if feature, ok := snapshot.Feature(FeatureSCRAMAlter); ok && feature.Supported {
		if _, probeErr := s.ListSCRAMCredentials(ctx, cfg); probeErr != nil {
			if code, classified := ClassifyError(probeErr); classified && code == ErrorCodeUnsupportedByCluster {
				snapshot.MarkUnsupported(FeatureSCRAMAlter, "Kafka advertises the SCRAM management API but rejects runtime requests; dynamic SCRAM credential management is unavailable in this broker/controller mode")
			}
		}
	}
	s.featureCache.set(key, snapshot, now)
	return snapshot, nil
}

func (s Service) ListPartitionReassignments(ctx context.Context, cfg ClusterConfig) ([]PartitionReassignment, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]PartitionReassignment, error) {
		reassignments, err := admin.ListPartitionReassignments()
		if err != nil || len(reassignments) == 0 {
			return reassignments, err
		}
		brokerIDs := reassignmentProgressBrokerIDs(reassignments)
		if len(brokerIDs) == 0 {
			return reassignments, nil
		}
		now := time.Now().UTC()
		replicas, capturedAt, cached := s.reassignmentProgressCache.get(cfg.ID, now)
		if !cached {
			unlock := s.reassignmentProgressCache.lockLoad(cfg.ID)
			defer unlock()
			now = time.Now().UTC()
			replicas, capturedAt, cached = s.reassignmentProgressCache.get(cfg.ID, now)
			if !cached {
				replicas, err = admin.DescribeBrokerLogDirectories(brokerIDs)
				if err != nil {
					return reassignments, nil
				}
				s.reassignmentProgressCache.set(cfg.ID, now, replicas)
				capturedAt = now
			}
		}
		reassignments = estimateReassignmentProgress(reassignments, replicas)
		for index := range reassignments {
			if reassignments[index].ProgressAvailable {
				reassignments[index].ProgressUpdatedAt = capturedAt
			}
		}
		return reassignments, nil
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka partition reassignments: %w", err)
	}
	return result, nil
}

func reassignmentProgressBrokerIDs(reassignments []PartitionReassignment) []int32 {
	seen := make(map[int32]struct{})
	for _, reassignment := range reassignments {
		for _, brokerID := range append(append([]int32{}, reassignment.AddingReplicas...), reassignment.RemovingReplicas...) {
			seen[brokerID] = struct{}{}
		}
	}
	ids := make([]int32, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func estimateReassignmentProgress(reassignments []PartitionReassignment, replicas []BrokerLogDirectoryReplica) []PartitionReassignment {
	sizes := make(map[string]map[int32]int64)
	for _, replica := range replicas {
		key := fmt.Sprintf("%s\x00%d", replica.Topic, replica.Partition)
		if sizes[key] == nil {
			sizes[key] = make(map[int32]int64)
		}
		if replica.SizeBytes > sizes[key][replica.BrokerID] {
			sizes[key][replica.BrokerID] = replica.SizeBytes
		}
	}
	for index := range reassignments {
		item := &reassignments[index]
		if len(item.AddingReplicas) == 0 || len(item.RemovingReplicas) == 0 {
			continue
		}
		partitionSizes := sizes[fmt.Sprintf("%s\x00%d", item.Topic, item.Partition)]
		var sourceBytes int64
		for _, brokerID := range item.RemovingReplicas {
			if partitionSizes[brokerID] > sourceBytes {
				sourceBytes = partitionSizes[brokerID]
			}
		}
		if sourceBytes <= 0 {
			continue
		}
		targetCount := int64(len(item.AddingReplicas))
		if sourceBytes > math.MaxInt64/targetCount {
			continue
		}
		var copiedBytes int64
		allTargetsPresent := true
		for _, brokerID := range item.AddingReplicas {
			size, ok := partitionSizes[brokerID]
			if !ok || size <= 0 || copiedBytes > math.MaxInt64-size {
				allTargetsPresent = false
				break
			}
			copiedBytes += size
		}
		if !allTargetsPresent {
			continue
		}
		estimatedBytes := sourceBytes * targetCount
		percent := int64(99)
		if copiedBytes < estimatedBytes {
			percent = int64(float64(copiedBytes) / float64(estimatedBytes) * 100)
		}
		item.ProgressAvailable = true
		item.ProgressPercent = int32(percent)
		item.CopiedBytes = copiedBytes
		item.EstimatedBytes = estimatedBytes
	}
	return reassignments
}

func (s Service) PlanPartitionReassignment(ctx context.Context, cfg ClusterConfig, request PartitionReassignmentRequest) (PartitionReassignmentPlan, error) {
	const operation = "partition_reassignment.preview"
	target := OperationTarget{Type: "partition_reassignment", Topic: strings.TrimSpace(request.Topic)}
	if len(request.Changes) > 0 {
		target.Partition = request.Changes[0].Partition
		target.HasPartition = true
	}
	if err := cfg.Validate(); err != nil {
		return PartitionReassignmentPlan{}, &OperationError{Code: ErrorCodeInvalidRequest, Operation: operation, Target: target, Err: err}
	}
	if strings.TrimSpace(request.Topic) == "" || len(request.Changes) == 0 {
		return PartitionReassignmentPlan{}, &OperationError{Code: ErrorCodeInvalidRequest, Operation: operation, Target: target, Err: fmt.Errorf("topic and at least one partition change are required")}
	}
	if err := s.requireFeature(ctx, cfg, FeatureReassignmentAlter, operation, target); err != nil {
		return PartitionReassignmentPlan{}, err
	}
	return executeAdmin(ctx, s, cfg, func(admin AdminClient) (PartitionReassignmentPlan, error) {
		brokers, _, err := admin.DescribeCluster()
		if err != nil {
			return PartitionReassignmentPlan{}, fmt.Errorf("describe Kafka brokers for reassignment preview: %w", err)
		}
		topics, err := admin.DescribeTopics([]string{request.Topic})
		if err != nil {
			return PartitionReassignmentPlan{}, fmt.Errorf("describe topic for reassignment preview: %w", err)
		}
		if len(topics) == 0 {
			return PartitionReassignmentPlan{}, &OperationError{Code: ErrorCodeNotFound, Operation: operation, Target: target, Err: fmt.Errorf("topic %q was not found", request.Topic)}
		}
		current := make(map[int32][]int32, len(topics[0].Partitions))
		for _, partition := range topics[0].Partitions {
			current[partition.ID] = append([]int32(nil), partition.Replicas...)
		}
		changes := make([]PartitionReassignmentChange, 0, len(request.Changes))
		for _, requested := range request.Changes {
			replicas, ok := current[requested.Partition]
			if !ok {
				return PartitionReassignmentPlan{}, &OperationError{Code: ErrorCodeNotFound, Operation: operation, Target: OperationTarget{Type: "partition_reassignment", Topic: strings.TrimSpace(request.Topic), Partition: requested.Partition, HasPartition: true}, Err: fmt.Errorf("partition %d was not found", requested.Partition)}
			}
			changes = append(changes, PartitionReassignmentChange{Partition: requested.Partition, CurrentReplicas: replicas, TargetReplicas: append([]int32(nil), requested.TargetReplicas...)})
		}
		plan, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{Topic: request.Topic, Changes: changes}, brokerIDsFromAdminBrokers(brokers))
		if err != nil {
			return PartitionReassignmentPlan{}, &OperationError{Code: ErrorCodeInvalidRequest, Operation: operation, Target: target, Err: err}
		}
		return plan, nil
	})
}

func (s Service) AlterPartitionReassignments(ctx context.Context, cfg ClusterConfig, request AlterPartitionReassignmentsRequest) (OperationResult, error) {
	const operation = "partition_reassignment.alter"
	targets := reassignmentTargets(request.Plan.Topic, reassignmentPartitions(request.Plan.Changes))
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if _, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
		Topic:   request.Plan.Topic,
		Changes: reassignmentPlanChangesAsRequest(request.Plan.Changes),
	}, nil); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureReassignmentAlter, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}

	err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error {
		brokers, _, err := admin.DescribeCluster()
		if err != nil {
			return fmt.Errorf("describe kafka brokers for partition reassignment: %w", err)
		}
		if _, err := BuildPartitionReassignmentPlan(PartitionReassignmentRequest{
			Topic:   request.Plan.Topic,
			Changes: reassignmentPlanChangesAsRequest(request.Plan.Changes),
		}, brokerIDsFromAdminBrokers(brokers)); err != nil {
			return err
		}
		return admin.AlterPartitionReassignments(request)
	})
	if err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSubmitted), nil
}

func (s Service) CancelPartitionReassignments(ctx context.Context, cfg ClusterConfig, request CancelPartitionReassignmentsRequest) (OperationResult, error) {
	const operation = "partition_reassignment.cancel"
	targets := reassignmentTargets(request.Topic, request.Partitions)
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := ValidateCancelPartitionReassignmentsRequest(request); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureReassignmentAlter, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.CancelPartitionReassignments(request) }); err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSubmitted), nil
}

func reassignmentPartitions(changes []PartitionReassignmentPlanChange) []int32 {
	partitions := make([]int32, 0, len(changes))
	for _, change := range changes {
		partitions = append(partitions, change.Partition)
	}
	return partitions
}

func reassignmentTargets(topic string, partitions []int32) []OperationTarget {
	targets := make([]OperationTarget, 0, len(partitions))
	for _, partition := range partitions {
		targets = append(targets, OperationTarget{Type: "partition_reassignment", Topic: strings.TrimSpace(topic), Partition: partition, HasPartition: true})
	}
	return targets
}

func targetOperationResult(operation string, operationTargets []OperationTarget, status OperationStatus) OperationResult {
	targets := make([]TargetResult, 0, len(operationTargets))
	for _, target := range operationTargets {
		targets = append(targets, TargetResult{Target: target, Status: status})
	}
	return NewOperationResult(operation, targets)
}

func reassignmentPlanChangesAsRequest(changes []PartitionReassignmentPlanChange) []PartitionReassignmentChange {
	requestChanges := make([]PartitionReassignmentChange, 0, len(changes))
	for _, change := range changes {
		requestChanges = append(requestChanges, PartitionReassignmentChange{
			Partition:       change.Partition,
			CurrentReplicas: cloneInt32s(change.CurrentReplicas),
			TargetReplicas:  cloneInt32s(change.TargetReplicas),
		})
	}
	return requestChanges
}

func brokerIDsFromAdminBrokers(brokers []Broker) []int32 {
	ids := make([]int32, 0, len(brokers))
	for _, broker := range brokers {
		ids = append(ids, broker.ID)
	}
	return ids
}

func (s Service) ListBrokerConfigs(ctx context.Context, cfg ClusterConfig) ([]BrokerConfig, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]BrokerConfig, error) {
		return admin.ListBrokerConfigs()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka broker configs: %w", err)
	}
	return result, nil
}
