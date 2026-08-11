package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

type OperationStatus string

const (
	OperationRequested      OperationStatus = "requested"
	OperationRunning        OperationStatus = "running"
	OperationSubmitted      OperationStatus = "submitted"
	OperationSucceeded      OperationStatus = "succeeded"
	OperationFailed         OperationStatus = "failed"
	OperationPartial        OperationStatus = "partial"
	OperationOutcomeUnknown OperationStatus = "outcome_unknown"
	OperationReconciled     OperationStatus = "reconciled"
	OperationCancelled      OperationStatus = "cancelled"
)

type OperationRecord struct {
	ID              string
	IdempotencyKey  string
	PrincipalSource string
	PrincipalID     string
	RequestID       string
	ClusterID       string
	ClusterName     string
	Operation       string
	Status          OperationStatus
	TargetJSON      string
	ResultJSON      string
	ErrorMessage    string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	StartedAt       time.Time
	CompletedAt     time.Time
}

type OperationListRequest struct {
	ClusterID, PrincipalSource, PrincipalID string
	Filter                                  string
	Limit                                   int
	Descending                              bool
	CursorUpdatedAt                         time.Time
	CursorID                                string
	FieldMask                               []string
	Timeout                                 time.Duration
}

type OperationPage struct {
	Operations []OperationRecord
	Total      int
	Next       *OperationRecord
}

func (s *Store) CreateOperation(ctx context.Context, operation OperationRecord) (OperationRecord, bool, error) {
	if err := validateNewOperation(operation); err != nil {
		return OperationRecord{}, false, err
	}
	now := time.Now().UTC()
	if operation.CreatedAt.IsZero() {
		operation.CreatedAt = now
	}
	operation.UpdatedAt = operation.CreatedAt
	if operation.Status == "" {
		operation.Status = OperationRequested
	}
	if operation.TargetJSON == "" {
		operation.TargetJSON = "{}"
	}
	if operation.ResultJSON == "" {
		operation.ResultJSON = "{}"
	}
	query := `INSERT INTO operations (
id, idempotency_key, principal_source, principal_id, request_id,
cluster_id, cluster_name, operation, status, target_json, result_json,
error_message, created_at, updated_at
) VALUES (` + placeholders(14) + `)
ON CONFLICT (principal_source, principal_id, cluster_id, operation, idempotency_key)
WHERE idempotency_key <> '' DO NOTHING`
	result, err := s.db.ExecContext(ctx, query,
		operation.ID, operation.IdempotencyKey, operation.PrincipalSource, operation.PrincipalID, operation.RequestID,
		operation.ClusterID, operation.ClusterName, operation.Operation, operation.Status, operation.TargetJSON, operation.ResultJSON,
		operation.ErrorMessage, operation.CreatedAt, operation.UpdatedAt,
	)
	if err != nil {
		return OperationRecord{}, false, fmt.Errorf("create operation: %w", err)
	}
	created, err := result.RowsAffected()
	if err != nil {
		return OperationRecord{}, false, fmt.Errorf("read create operation result: %w", err)
	}
	if created == 1 {
		return operation, true, nil
	}
	existing, err := s.GetOperationByIdempotencyKey(ctx, operation.PrincipalSource, operation.PrincipalID, operation.ClusterID, operation.Operation, operation.IdempotencyKey)
	return existing, false, err
}

func (s *Store) GetOperation(ctx context.Context, id string) (OperationRecord, error) {
	return scanOperation(s.db.QueryRowContext(ctx, operationSelect+` WHERE id = $1`, strings.TrimSpace(id)))
}

func (s *Store) GetOperationByIdempotencyKey(ctx context.Context, source, principalID, clusterID, operation, key string) (OperationRecord, error) {
	return scanOperation(s.db.QueryRowContext(ctx, operationSelect+`
WHERE principal_source = $1 AND principal_id = $2 AND cluster_id = $3 AND operation = $4 AND idempotency_key = $5`, source, principalID, clusterID, operation, key))
}

func (s *Store) ListOperations(ctx context.Context, clusterID, source, principalID string, limit int) ([]OperationRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	query := operationSelect + ` WHERE ($1 = '' OR cluster_id = $1)
AND ($2 = '' OR principal_source = $2) AND ($3 = '' OR principal_id = $3)
ORDER BY updated_at DESC, id DESC LIMIT $4`
	rows, err := s.db.QueryContext(ctx, query, clusterID, source, principalID, limit)
	if err != nil {
		return nil, fmt.Errorf("list operations: %w", err)
	}
	defer rows.Close()
	var operations []OperationRecord
	for rows.Next() {
		operation, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		operations = append(operations, operation)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate operations: %w", err)
	}
	return operations, nil
}

func (s *Store) ListOperationsPage(ctx context.Context, request OperationListRequest) (OperationPage, error) {
	if request.Limit <= 0 || request.Limit > 500 {
		request.Limit = 100
	}
	request.Filter = strings.ToLower(strings.TrimSpace(request.Filter))
	baseWhere := ` WHERE ($1 = '' OR cluster_id = $1)
AND ($2 = '' OR principal_source = $2) AND ($3 = '' OR principal_id = $3)
AND ($4 = '' OR LOWER(operation || ' ' || status) LIKE '%' || $4 || '%')`
	args := []any{request.ClusterID, request.PrincipalSource, request.PrincipalID, request.Filter}
	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM operations`+baseWhere, args...).Scan(&total); err != nil {
		return OperationPage{}, fmt.Errorf("count operations: %w", err)
	}
	where := baseWhere
	if !request.CursorUpdatedAt.IsZero() || request.CursorID != "" {
		if request.CursorUpdatedAt.IsZero() || strings.TrimSpace(request.CursorID) == "" {
			return OperationPage{}, fmt.Errorf("operation cursor timestamp and id must be provided together")
		}
		operator := ">"
		if request.Descending {
			operator = "<"
		}
		where += fmt.Sprintf(" AND (updated_at %s $5 OR (updated_at = $5 AND id %s $6))", operator, operator)
		args = append(args, request.CursorUpdatedAt, request.CursorID)
	}
	direction := "ASC"
	if request.Descending {
		direction = "DESC"
	}
	args = append(args, request.Limit+1)
	query := operationSelect + where + " ORDER BY updated_at " + direction + ", id " + direction + fmt.Sprintf(" LIMIT $%d", len(args))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return OperationPage{}, fmt.Errorf("list operation page: %w", err)
	}
	defer rows.Close()
	operations := make([]OperationRecord, 0, request.Limit+1)
	for rows.Next() {
		operation, scanErr := scanOperation(rows)
		if scanErr != nil {
			return OperationPage{}, scanErr
		}
		operations = append(operations, operation)
	}
	if err := rows.Err(); err != nil {
		return OperationPage{}, fmt.Errorf("iterate operation page: %w", err)
	}
	page := OperationPage{Operations: operations, Total: total}
	if len(page.Operations) > request.Limit {
		page.Operations = page.Operations[:request.Limit]
		last := page.Operations[len(page.Operations)-1]
		page.Next = &last
	}
	return page, nil
}

func (s *Store) ListRecoverableOperations(ctx context.Context, limit int) ([]OperationRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, operationSelect+`
WHERE status IN ('requested', 'running', 'submitted', 'outcome_unknown')
ORDER BY updated_at, id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list recoverable operations: %w", err)
	}
	defer rows.Close()
	var operations []OperationRecord
	for rows.Next() {
		operation, err := scanOperation(rows)
		if err != nil {
			return nil, err
		}
		operations = append(operations, operation)
	}
	return operations, rows.Err()
}

func (s *Store) UpdateOperation(ctx context.Context, id string, next OperationStatus, resultJSON, errorMessage string) (OperationRecord, error) {
	current, err := s.GetOperation(ctx, id)
	if err != nil {
		return OperationRecord{}, err
	}
	if !validOperationTransition(current.Status, next) {
		return OperationRecord{}, fmt.Errorf("invalid operation status transition %s -> %s", current.Status, next)
	}
	if resultJSON == "" {
		resultJSON = current.ResultJSON
	}
	now := time.Now().UTC()
	startedAt := nullableTime(current.StartedAt)
	if next == OperationRunning && current.StartedAt.IsZero() {
		startedAt = now
	}
	var completedAt any = nullableTime(current.CompletedAt)
	if operationTerminal(next) {
		completedAt = now
	}
	result, err := s.db.ExecContext(ctx, `UPDATE operations SET status=$1, result_json=$2, error_message=$3,
updated_at=$4, started_at=$5, completed_at=$6 WHERE id=$7 AND updated_at=$8`,
		next, resultJSON, errorMessage, now, startedAt, completedAt, current.ID, current.UpdatedAt)
	if err != nil {
		return OperationRecord{}, fmt.Errorf("update operation: %w", err)
	}
	updated, _ := result.RowsAffected()
	if updated != 1 {
		return OperationRecord{}, fmt.Errorf("operation changed concurrently")
	}
	return s.GetOperation(ctx, id)
}

const operationSelect = `SELECT id, idempotency_key, principal_source, principal_id, request_id,
cluster_id, cluster_name, operation, status, target_json, result_json, error_message,
created_at, updated_at, started_at, completed_at FROM operations`

type rowScanner interface{ Scan(...any) error }

func scanOperation(row rowScanner) (OperationRecord, error) {
	var operation OperationRecord
	var createdAt, updatedAt, startedAt, completedAt sql.NullTime
	err := row.Scan(&operation.ID, &operation.IdempotencyKey, &operation.PrincipalSource, &operation.PrincipalID, &operation.RequestID,
		&operation.ClusterID, &operation.ClusterName, &operation.Operation, &operation.Status, &operation.TargetJSON, &operation.ResultJSON,
		&operation.ErrorMessage, &createdAt, &updatedAt, &startedAt, &completedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return OperationRecord{}, ErrNotFound
	}
	if err != nil {
		return OperationRecord{}, fmt.Errorf("scan operation: %w", err)
	}
	operation.CreatedAt = createdAt.Time.UTC()
	operation.UpdatedAt = updatedAt.Time.UTC()
	operation.StartedAt = startedAt.Time.UTC()
	operation.CompletedAt = completedAt.Time.UTC()
	return operation, nil
}

func validateNewOperation(operation OperationRecord) error {
	if strings.TrimSpace(operation.ID) == "" || strings.TrimSpace(operation.PrincipalSource) == "" || strings.TrimSpace(operation.PrincipalID) == "" || strings.TrimSpace(operation.ClusterID) == "" || strings.TrimSpace(operation.Operation) == "" {
		return fmt.Errorf("operation id, principal, cluster and operation are required")
	}
	if operation.Status != "" && operation.Status != OperationRequested {
		return fmt.Errorf("new operation status must be requested")
	}
	return nil
}

func validOperationTransition(current, next OperationStatus) bool {
	if current == next {
		return true
	}
	if operationTerminal(current) {
		return false
	}
	if current == OperationOutcomeUnknown {
		return next == OperationSubmitted || next == OperationReconciled || next == OperationFailed || next == OperationSucceeded
	}
	switch next {
	case OperationRunning, OperationSubmitted, OperationSucceeded, OperationFailed, OperationPartial, OperationOutcomeUnknown, OperationCancelled:
		return true
	default:
		return false
	}
}

func operationTerminal(status OperationStatus) bool {
	switch status {
	case OperationSucceeded, OperationFailed, OperationPartial, OperationReconciled, OperationCancelled:
		return true
	default:
		return false
	}
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value
}
