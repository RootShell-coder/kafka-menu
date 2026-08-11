package kafka

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

func (s Service) ListClientQuotas(ctx context.Context, cfg ClusterConfig) ([]ClientQuota, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]ClientQuota, error) {
		return admin.ListClientQuotas()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka client quotas: %w", err)
	}
	return result, nil
}

func (s Service) AlterClientQuota(ctx context.Context, cfg ClusterConfig, request AlterClientQuotaRequest) (OperationResult, error) {
	const operation = "quota.alter"
	target := OperationTarget{Type: "client_quota", Name: formatClientQuotaEntity(request.Entity) + ":" + strings.TrimSpace(request.ConfigKey)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateAlterClientQuotaRequest(request); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureQuotaAlter, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.AlterClientQuota(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, request.ValidateOnly), nil
}

func validateAlterClientQuotaRequest(request AlterClientQuotaRequest) error {
	configKey := strings.TrimSpace(request.ConfigKey)
	if len(request.Entity) < 1 || len(request.Entity) > 2 {
		return fmt.Errorf("client quota entity requires one component or the user/client-id pair")
	}
	seen := map[string]struct{}{}
	for _, component := range request.Entity {
		entityType := strings.ToLower(strings.TrimSpace(component.Type))
		match := strings.ToLower(strings.TrimSpace(component.Match))
		if entityType != "user" && entityType != "client-id" && entityType != "ip" {
			return fmt.Errorf("unsupported client quota entity type %q", component.Type)
		}
		if _, exists := seen[entityType]; exists {
			return fmt.Errorf("client quota entity type %s is duplicated", entityType)
		}
		seen[entityType] = struct{}{}
		if match != "exact" && match != "default" {
			return fmt.Errorf("client quota entity match must be exact or default")
		}
		if match == "exact" && strings.TrimSpace(component.Name) == "" {
			return fmt.Errorf("exact client quota entity name is required")
		}
		if match == "default" && strings.TrimSpace(component.Name) != "" {
			return fmt.Errorf("default client quota entity must not have a name")
		}
	}
	if len(request.Entity) == 2 {
		if _, user := seen["user"]; !user {
			return fmt.Errorf("composite client quota entity must contain user and client-id")
		}
		if _, clientID := seen["client-id"]; !clientID {
			return fmt.Errorf("composite client quota entity must contain user and client-id")
		}
	}
	if configKey == "" {
		return fmt.Errorf("client quota config key is required")
	}
	if !request.Remove && request.Value <= 0 {
		return fmt.Errorf("client quota value must be greater than zero")
	}
	return nil
}

func formatClientQuotaEntity(components []ClientQuotaEntityComponent) string {
	parts := make([]string, 0, len(components))
	for _, component := range components {
		name := strings.TrimSpace(component.Name)
		if strings.EqualFold(component.Match, "default") {
			name = "<default>"
		}
		parts = append(parts, strings.ToLower(strings.TrimSpace(component.Type))+"="+name)
	}
	sort.Strings(parts)
	return strings.Join(parts, ", ")
}
