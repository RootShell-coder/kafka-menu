package kafka

import (
	"context"
	"fmt"
	"strings"
)

func (s Service) ListSCRAMCredentials(ctx context.Context, cfg ClusterConfig) ([]SCRAMCredential, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	result, err := executeAdmin(ctx, s, cfg, func(admin AdminClient) ([]SCRAMCredential, error) {
		return admin.ListSCRAMCredentials()
	})
	if err != nil {
		return nil, fmt.Errorf("list kafka SCRAM credentials: %w", err)
	}
	return result, nil
}

func (s Service) UpsertSCRAMCredential(ctx context.Context, cfg ClusterConfig, request UpsertSCRAMCredentialRequest) (OperationResult, error) {
	const operation = "scram.upsert"
	target := OperationTarget{Type: "scram_credential", Name: strings.TrimSpace(request.User) + ":" + strings.TrimSpace(request.Mechanism)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateSCRAMMutation(request.User, request.Mechanism); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if request.Iterations < 4096 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("SCRAM iterations must be at least 4096"), false, false)
	}
	if len(request.Password) == 0 {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, fmt.Errorf("SCRAM password is required"), false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureSCRAMAlter, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}
	password := append([]byte(nil), request.Password...)
	defer clear(password)
	request.Password = password
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.UpsertSCRAMCredential(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func (s Service) DeleteSCRAMCredential(ctx context.Context, cfg ClusterConfig, request DeleteSCRAMCredentialRequest) (OperationResult, error) {
	const operation = "scram.delete"
	target := OperationTarget{Type: "scram_credential", Name: strings.TrimSpace(request.User) + ":" + strings.TrimSpace(request.Mechanism)}
	if err := cfg.Validate(); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := validateSCRAMMutation(request.User, request.Mechanism); err != nil {
		return failedOperation(operation, target, ErrorCodeInvalidRequest, err, false, false)
	}
	if err := s.requireFeature(ctx, cfg, FeatureSCRAMAlter, operation, target); err != nil {
		code, retriable, unknown := operationErrorMetadata(err)
		return failedOperation(operation, target, code, err, retriable, unknown)
	}
	if err := executeAdminCommand(ctx, s, cfg, func(admin AdminClient) error { return admin.DeleteSCRAMCredential(request) }); err != nil {
		return failedExecutedWrite(operation, []OperationTarget{target}, err)
	}
	return completedOperation(operation, target, false), nil
}

func validateSCRAMMutation(user, mechanism string) error {
	if strings.TrimSpace(user) == "" {
		return fmt.Errorf("SCRAM user is required")
	}
	_, err := saramaSCRAMMechanism(mechanism)
	return err
}
