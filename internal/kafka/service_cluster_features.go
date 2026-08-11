package kafka

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

func (s Service) ListClusterFeatureLevels(ctx context.Context, cfg ClusterConfig) (ClusterFeatureLevels, error) {
	if err := cfg.Validate(); err != nil {
		return ClusterFeatureLevels{}, err
	}
	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (ClusterFeatureLevels, error) { return admin.ListClusterFeatureLevels() })
	if err != nil {
		return ClusterFeatureLevels{}, fmt.Errorf("list Kafka cluster feature levels: %w", err)
	}
	return result, nil
}

func (s Service) PlanClusterFeatureUpdates(ctx context.Context, cfg ClusterConfig, updates []ClusterFeatureUpdate) (ClusterFeatureUpdatePlan, error) {
	if err := cfg.Validate(); err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	target := OperationTarget{Type: "cluster_features", Name: cfg.ID}
	if err := s.requireFeature(ctx, cfg, FeatureClusterUpdateFeatures, "cluster.update_features.preview", target); err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	normalized, err := normalizeClusterFeatureUpdates(updates)
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	levels, err := s.ListClusterFeatureLevels(ctx, cfg)
	if err != nil {
		return ClusterFeatureUpdatePlan{}, err
	}
	return buildClusterFeatureUpdatePlan(levels, normalized)
}

func (s Service) UpdateClusterFeatures(ctx context.Context, cfg ClusterConfig, request UpdateClusterFeaturesRequest) (OperationResult, error) {
	const operation = "cluster.update_features"
	targets := make([]OperationTarget, 0, len(request.Plan.Updates))
	for _, update := range request.Plan.Updates {
		targets = append(targets, OperationTarget{Type: "cluster_feature", Name: update.Name})
	}
	if len(targets) == 0 {
		targets = []OperationTarget{{Type: "cluster_features", Name: cfg.ID}}
	}
	if err := cfg.Validate(); err != nil {
		return failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureClusterUpdateFeatures, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedTargetOperation(operation, targets, code, err, retriable, unknown)
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (OperationResult, error) {
		levels, err := admin.ListClusterFeatureLevels()
		if err != nil {
			return OperationResult{}, err
		}
		updates := make([]ClusterFeatureUpdate, 0, len(request.Plan.Updates))
		for _, planned := range request.Plan.Updates {
			updates = append(updates, ClusterFeatureUpdate{Name: planned.Name, MaxVersionLevel: planned.TargetLevel, AllowDowngrade: planned.AllowDowngrade})
		}
		current, err := buildClusterFeatureUpdatePlan(levels, updates)
		if err != nil {
			return OperationResult{}, err
		}
		if !equalClusterFeaturePlans(request.Plan, current) {
			return OperationResult{}, &OperationError{Code: ErrorCodeConflict, Operation: operation, Target: targets[0], Err: fmt.Errorf("cluster feature preview is stale; preview again before applying")}
		}
		results, updateErr := admin.UpdateClusterFeatures(updates)
		if updateErr != nil && len(results) == 0 {
			return OperationResult{}, updateErr
		}
		if updateErr == nil && len(results) == 0 {
			targetResults := make([]TargetResult, 0, len(updates))
			for _, update := range updates {
				targetResults = append(targetResults, TargetResult{Target: OperationTarget{Type: "cluster_feature", Name: update.Name}, Status: OperationStatusSubmitted})
			}
			return NewOperationResult(operation, targetResults), nil
		}
		byName := make(map[string]ClusterFeatureUpdateResult, len(results))
		for _, item := range results {
			byName[item.Name] = item
		}
		targetResults := make([]TargetResult, 0, len(updates))
		for _, update := range updates {
			item, ok := byName[update.Name]
			if !ok {
				missingErr := error(fmt.Errorf("Kafka returned no result for feature"))
				code := ErrorCodeInternal
				retriable := false
				unknown := false
				if updateErr != nil {
					missingErr = updateErr
					code, retriable = classifyKafkaError(updateErr)
					unknown = executedWriteOutcomeUnknown(updateErr)
				}
				status := OperationStatusFailed
				if unknown {
					status = OperationStatusOutcomeUnknown
				}
				targetResults = append(targetResults, TargetResult{Target: OperationTarget{Type: "cluster_feature", Name: update.Name}, Status: status, Error: &OperationError{Code: code, Operation: operation, Retriable: retriable, OutcomeUnknown: unknown, Err: missingErr}})
				continue
			}
			if item.Code != "" {
				message := item.ErrorMessage
				if message == "" {
					message = string(item.Code)
				}
				targetResults = append(targetResults, TargetResult{Target: OperationTarget{Type: "cluster_feature", Name: update.Name}, Status: OperationStatusFailed, Error: &OperationError{Code: item.Code, Operation: operation, Retriable: item.Retriable, Err: fmt.Errorf("%s", message)}})
				continue
			}
			targetResults = append(targetResults, TargetResult{Target: OperationTarget{Type: "cluster_feature", Name: update.Name}, Status: OperationStatusSubmitted})
		}
		return NewOperationResult(operation, targetResults), updateErr
	})
	if err != nil {
		if len(result.Targets) > 0 {
			s.InvalidateClusterFeatures(cfg.ID)
			return result, err
		}
		return failedExecutedWrite(operation, targets, err)
	}
	s.InvalidateClusterFeatures(cfg.ID)
	return result, nil
}

func normalizeClusterFeatureUpdates(updates []ClusterFeatureUpdate) ([]ClusterFeatureUpdate, error) {
	if len(updates) == 0 || len(updates) > 100 {
		return nil, fmt.Errorf("between 1 and 100 feature updates are required")
	}
	seen := map[string]struct{}{}
	normalized := make([]ClusterFeatureUpdate, 0, len(updates))
	for _, update := range updates {
		update.Name = strings.TrimSpace(update.Name)
		if update.Name == "" || len(update.Name) > 255 {
			return nil, fmt.Errorf("feature name is required and must not exceed 255 bytes")
		}
		if update.MaxVersionLevel < 0 {
			return nil, fmt.Errorf("feature %s target level must not be negative", update.Name)
		}
		if _, exists := seen[update.Name]; exists {
			return nil, fmt.Errorf("feature %s is duplicated", update.Name)
		}
		seen[update.Name] = struct{}{}
		normalized = append(normalized, update)
	}
	sort.Slice(normalized, func(i, j int) bool { return normalized[i].Name < normalized[j].Name })
	return normalized, nil
}

func buildClusterFeatureUpdatePlan(levels ClusterFeatureLevels, updates []ClusterFeatureUpdate) (ClusterFeatureUpdatePlan, error) {
	byName := make(map[string]ClusterFeatureLevel, len(levels.Features))
	for _, feature := range levels.Features {
		byName[feature.Name] = feature
	}
	plan := ClusterFeatureUpdatePlan{Epoch: levels.Epoch, Updates: make([]ClusterFeaturePlannedUpdate, 0, len(updates))}
	for _, update := range updates {
		feature, ok := byName[update.Name]
		if !ok {
			return ClusterFeatureUpdatePlan{}, fmt.Errorf("feature %s is not supported by every broker", update.Name)
		}
		current := int16(0)
		if feature.Finalized {
			current = feature.FinalizedMax
		}
		if update.MaxVersionLevel != 0 && (update.MaxVersionLevel < feature.SupportedMin || update.MaxVersionLevel > feature.SupportedMax) {
			return ClusterFeatureUpdatePlan{}, fmt.Errorf("feature %s target level %d is outside supported range %d..%d", update.Name, update.MaxVersionLevel, feature.SupportedMin, feature.SupportedMax)
		}
		if update.MaxVersionLevel == current {
			return ClusterFeatureUpdatePlan{}, fmt.Errorf("feature %s is already at level %d", update.Name, current)
		}
		if update.MaxVersionLevel < current && !update.AllowDowngrade {
			return ClusterFeatureUpdatePlan{}, fmt.Errorf("feature %s downgrade or deletion requires allow_downgrade", update.Name)
		}
		// The protocol upgrade type describes the direction of the actual change,
		// not the state of a UI checkbox. Ignore an unnecessary downgrade opt-in
		// for upgrades so Kafka receives UPGRADE rather than SAFE_DOWNGRADE.
		allowDowngrade := update.MaxVersionLevel < current
		plan.Updates = append(plan.Updates, ClusterFeaturePlannedUpdate{Name: update.Name, SupportedMin: feature.SupportedMin, SupportedMax: feature.SupportedMax, CurrentFinalized: current, TargetLevel: update.MaxVersionLevel, AllowDowngrade: allowDowngrade})
	}
	return plan, nil
}

func equalClusterFeaturePlans(left, right ClusterFeatureUpdatePlan) bool {
	if left.Epoch != right.Epoch || len(left.Updates) != len(right.Updates) {
		return false
	}
	for i := range left.Updates {
		if left.Updates[i] != right.Updates[i] {
			return false
		}
	}
	return true
}
