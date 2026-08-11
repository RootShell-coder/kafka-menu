package kafka

import (
	"context"
	"fmt"
	"strings"
)

func (s Service) ListACLs(ctx context.Context, cfg ClusterConfig) ([]ACLBinding, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]ACLBinding, error) {
		return admin.ListACLs()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka ACLs: %w", err)
	}
	return result, nil
}

func (s Service) CreateACL(ctx context.Context, cfg ClusterConfig, request CreateACLRequest) (OperationResult, error) {
	const operation = "acl.create"
	target := aclOperationTarget(request.Binding)
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateACLBinding(request.Binding, false); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureACLCreate, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}

	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.CreateACL(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func (s Service) CreateACLBatch(ctx context.Context, cfg ClusterConfig, request CreateACLBatchRequest) (OperationResult, error) {
	const operation = "acl.create_batch"
	if err := cfg.Validate(); err != nil {
		result, resultErr := failedTargetOperation(operation, nil, ErrorCodeInvalidRequest, err, false, false)
		return result, resultErr
	}
	if len(request.Bindings) < 1 || len(request.Bindings) > 100 {
		result, resultErr := failedTargetOperation(operation, nil, ErrorCodeInvalidRequest, fmt.Errorf("ACL batch must contain between 1 and 100 bindings"), false, false)
		return result, resultErr
	}
	targets := make([]OperationTarget, 0, len(request.Bindings))
	seen := make(map[string]struct{}, len(request.Bindings))
	for index, binding := range request.Bindings {
		target := aclOperationTarget(binding)
		targets = append(targets, target)
		if err := validateACLBinding(binding, false); err != nil {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("binding %d: %w", index+1, err), false, false)
			return result, resultErr
		}
		key := strings.ToLower(target.Name)
		if _, exists := seen[key]; exists {
			result, resultErr := failedTargetOperation(operation, targets, ErrorCodeInvalidRequest, fmt.Errorf("binding %d duplicates an earlier ACL", index+1), false, false)
			return result, resultErr
		}
		seen[key] = struct{}{}
	}
	if err := s.requireFeature(ctx, cfg, FeatureACLCreate, operation, targets[0]); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		result, resultErr := failedTargetOperation(operation, targets, code, err, retriable, unknown)
		return result, resultErr
	}
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.CreateACLBatch(request) }); err != nil {
		return failedExecutedWrite(operation, targets, err)
	}
	return targetOperationResult(operation, targets, OperationStatusSucceeded), nil
}

func (s Service) DeleteACL(ctx context.Context, cfg ClusterConfig, request DeleteACLRequest) (DeleteACLResult, error) {
	const operation = "acl.delete"
	target := aclOperationTarget(request.Binding)
	if err := cfg.Validate(); err != nil {
		return failedDeleteACL(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateACLBinding(request.Binding, false); err != nil {
		return failedDeleteACL(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureACLDelete, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedDeleteACL(operation, target, code, err, retriable, unknown)
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) (DeleteACLResult, error) {
		return admin.DeleteACL(request)
	})
	if err != nil {
		operationResult, operationErr := failedExecutedWrite(operation, []OperationTarget{target}, err)
		return DeleteACLResult{Operation: operationResult}, operationErr
	}
	result.Operation = completedOperation(operation, target, request.ValidateOnly)
	return result, nil
}

func aclOperationTarget(binding ACLBinding) OperationTarget {
	return OperationTarget{Type: "acl", Name: strings.Join([]string{
		strings.TrimSpace(binding.ResourceType), strings.TrimSpace(binding.ResourceName), strings.TrimSpace(binding.PatternType),
		strings.TrimSpace(binding.Principal), strings.TrimSpace(binding.Host), strings.TrimSpace(binding.Operation), strings.TrimSpace(binding.PermissionType),
	}, ":")}
}

func failedDeleteACL(operation string, target OperationTarget, code ErrorCode, cause error, retriable, outcomeUnknown bool) (DeleteACLResult, error) {
	result, err := failedOperation(operation, target, code, cause, retriable, outcomeUnknown)
	return DeleteACLResult{Operation: result}, err
}

func validateACLBinding(binding ACLBinding, allowAny bool) error {
	resourceType := strings.TrimSpace(binding.ResourceType)
	resourceName := strings.TrimSpace(binding.ResourceName)
	patternType := strings.TrimSpace(binding.PatternType)
	principal := strings.TrimSpace(binding.Principal)
	host := strings.TrimSpace(binding.Host)
	operation := strings.TrimSpace(binding.Operation)
	permissionType := strings.TrimSpace(binding.PermissionType)

	if !isAllowedACLValue(resourceType, []string{"Topic", "Group", "Cluster", "TransactionalID", "DelegationToken"}, allowAny) {
		return fmt.Errorf("unsupported ACL resource type %q", binding.ResourceType)
	}
	if resourceName == "" {
		return fmt.Errorf("ACL resource name is required")
	}
	if !isAllowedACLValue(patternType, []string{"Literal", "Prefixed"}, allowAny) {
		return fmt.Errorf("unsupported ACL pattern type %q", binding.PatternType)
	}
	if principal == "" {
		return fmt.Errorf("ACL principal is required")
	}
	if host == "" {
		return fmt.Errorf("ACL host is required")
	}
	if !isAllowedACLValue(operation, []string{"All", "Read", "Write", "Create", "Delete", "Alter", "Describe", "ClusterAction", "DescribeConfigs", "AlterConfigs", "IdempotentWrite"}, allowAny) {
		return fmt.Errorf("unsupported ACL operation %q", binding.Operation)
	}
	if !isAllowedACLValue(permissionType, []string{"Allow", "Deny"}, allowAny) {
		return fmt.Errorf("unsupported ACL permission type %q", binding.PermissionType)
	}
	return nil
}

func isAllowedACLValue(value string, allowed []string, allowAny bool) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	if allowAny && value == "any" {
		return true
	}
	for _, candidate := range allowed {
		if value == strings.ToLower(candidate) {
			return true
		}
	}
	return false
}
