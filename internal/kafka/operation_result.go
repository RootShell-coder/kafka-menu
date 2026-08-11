package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
)

type OperationStatus string

const (
	OperationStatusPreviewed      OperationStatus = "previewed"
	OperationStatusSubmitted      OperationStatus = "submitted"
	OperationStatusRunning        OperationStatus = "running"
	OperationStatusSucceeded      OperationStatus = "succeeded"
	OperationStatusFailed         OperationStatus = "failed"
	OperationStatusPartial        OperationStatus = "partial"
	OperationStatusOutcomeUnknown OperationStatus = "outcome_unknown"
)

type ErrorCode string

const (
	ErrorCodeInvalidRequest       ErrorCode = "invalid_request"
	ErrorCodeInvalidUpdateVersion ErrorCode = "invalid_update_version"
	ErrorCodeAuthentication       ErrorCode = "authentication_failed"
	ErrorCodeAuthorization        ErrorCode = "authorization_failed"
	ErrorCodeUnsupportedByCluster ErrorCode = "unsupported_by_cluster"
	ErrorCodeNotFound             ErrorCode = "not_found"
	ErrorCodeConflict             ErrorCode = "conflict"
	ErrorCodeThrottled            ErrorCode = "throttled"
	ErrorCodeBrokerUnavailable    ErrorCode = "broker_unavailable"
	ErrorCodeTimeout              ErrorCode = "timeout"
	ErrorCodePartial              ErrorCode = "partial_success"
	ErrorCodeInternal             ErrorCode = "internal"
)

type OperationTarget struct {
	Type         string
	Name         string
	Topic        string
	Partition    int32
	HasPartition bool
}

func (t OperationTarget) String() string {
	name := strings.TrimSpace(t.Name)
	if name == "" {
		name = strings.TrimSpace(t.Topic)
	}
	if t.HasPartition {
		if name == "" {
			return fmt.Sprintf("partition:%d", t.Partition)
		}
		return fmt.Sprintf("%s[%d]", name, t.Partition)
	}
	if name != "" {
		return name
	}
	return strings.TrimSpace(t.Type)
}

type OperationError struct {
	Code           ErrorCode
	Operation      string
	Target         OperationTarget
	Retriable      bool
	OutcomeUnknown bool
	Err            error
}

func (e *OperationError) Error() string {
	if e == nil {
		return ""
	}
	message := string(e.Code)
	if e.Err != nil {
		message = e.Err.Error()
	}
	if target := e.Target.String(); target != "" {
		message = target + ": " + message
	}
	if operation := strings.TrimSpace(e.Operation); operation != "" {
		message = operation + ": " + message
	}
	return message
}

func (e *OperationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func ErrorDetails(err error) (*OperationError, bool) {
	var operationError *OperationError
	if !errors.As(err, &operationError) {
		return nil, false
	}
	return operationError, true
}

// ClassifyError exposes the shared Sarama/wrapped-error classification without
// requiring presentation packages to import Sarama error values directly.
func ClassifyError(err error) (ErrorCode, bool) {
	if details, ok := ErrorDetails(err); ok {
		return details.Code, true
	}
	code, _ := classifyKafkaError(err)
	return code, code != ErrorCodeInternal
}

type TargetResult struct {
	Target OperationTarget
	Status OperationStatus
	Error  *OperationError
}

type OperationResult struct {
	Operation string
	Status    OperationStatus
	Targets   []TargetResult
}

func NewOperationResult(operation string, targets []TargetResult) OperationResult {
	result := OperationResult{
		Operation: strings.TrimSpace(operation),
		Status:    summarizeTargetResults(targets),
		Targets:   append([]TargetResult(nil), targets...),
	}
	return result
}

func completedOperation(operation string, target OperationTarget, preview bool) OperationResult {
	status := OperationStatusSucceeded
	if preview {
		status = OperationStatusPreviewed
	}
	return NewOperationResult(operation, []TargetResult{{Target: target, Status: status}})
}

func failedOperation(operation string, target OperationTarget, code ErrorCode, cause error, retriable, outcomeUnknown bool) (OperationResult, error) {
	return failedTargetOperation(operation, []OperationTarget{target}, code, cause, retriable, outcomeUnknown)
}

func failedTargetOperation(operation string, operationTargets []OperationTarget, code ErrorCode, cause error, retriable, outcomeUnknown bool) (OperationResult, error) {
	if code == ErrorCodeInternal {
		classifiedCode, classifiedRetriable := classifyKafkaError(cause)
		code = classifiedCode
		retriable = retriable || classifiedRetriable
	}
	operationError := &OperationError{
		Code:           code,
		Operation:      operation,
		Retriable:      retriable,
		OutcomeUnknown: outcomeUnknown,
		Err:            cause,
	}
	if len(operationTargets) > 0 {
		operationError.Target = operationTargets[0]
	}
	status := OperationStatusFailed
	if outcomeUnknown {
		status = OperationStatusOutcomeUnknown
	}
	targets := make([]TargetResult, 0, len(operationTargets))
	for _, target := range operationTargets {
		targetError := *operationError
		targetError.Target = target
		targets = append(targets, TargetResult{Target: target, Status: status, Error: &targetError})
	}
	return NewOperationResult(operation, targets), operationError
}

func operationErrorMetadata(err error) (ErrorCode, bool, bool) {
	details, ok := ErrorDetails(err)
	if !ok {
		return ErrorCodeInternal, false, false
	}
	return details.Code, details.Retriable, details.OutcomeUnknown
}

func failedExecutedWrite(operation string, targets []OperationTarget, err error) (OperationResult, error) {
	code, retriable := classifyKafkaError(err)
	outcomeUnknown := executedWriteOutcomeUnknown(err)
	return failedTargetOperation(operation, targets, code, err, retriable, outcomeUnknown)
}

func executedWriteOutcomeUnknown(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var networkError net.Error
	return errors.As(err, &networkError)
}

func summarizeTargetResults(targets []TargetResult) OperationStatus {
	if len(targets) == 0 {
		return OperationStatusFailed
	}

	first := targets[0].Status
	allSame := true
	for _, target := range targets {
		if target.Status == OperationStatusOutcomeUnknown || target.Error != nil && target.Error.OutcomeUnknown {
			return OperationStatusOutcomeUnknown
		}
		if target.Status != first {
			allSame = false
		}
	}
	if allSame {
		return first
	}
	return OperationStatusPartial
}
