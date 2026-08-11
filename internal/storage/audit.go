package storage

import (
	"context"
	"fmt"
	"time"
)

type AuditEvent struct {
	ID                int64
	Timestamp         time.Time
	PrincipalSource   string
	PrincipalID       string
	PrincipalUsername string
	PrincipalEmail    string
	SessionID         string
	RequestID         string
	RemoteAddress     string
	EffectiveGroupID  string
	Capability        string
	DecisionCode      string
	DecisionReason    string
	ClusterID         string
	ClusterName       string
	Operation         string
	TargetType        string
	TargetName        string
	RequestJSON       string
	Success           bool
	ErrorMessage      string
}

type AuditListRequest struct {
	Limit      int
	CursorID   int64
	Descending bool
	Filter     string
	Principal  string
	Cluster    string
	Operation  string
	Result     string
	From       time.Time
	To         time.Time
	Timeout    time.Duration
}

type AuditListPage struct {
	Events       []AuditEvent
	Total        int
	NextCursorID int64
}

func (s *Store) RecordAuditEvent(ctx context.Context, event AuditEvent) (int64, error) {
	return recordAuditEvent(ctx, s.db, event)
}

func recordAuditEvent(ctx context.Context, queryer sqlQueryExecutor, event AuditEvent) (int64, error) {
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Operation == "" {
		return 0, fmt.Errorf("audit operation is required")
	}

	query := fmt.Sprintf(`
INSERT INTO audit_events (
    timestamp, principal_source, principal_id, principal_username, principal_email,
    session_id, request_id, remote_address, effective_group_id,
    capability, decision_code, decision_reason,
    cluster_id, cluster_name, operation, target_type, target_name,
    request_json, success, error_message
) VALUES (%s)
`, placeholders(20))
	args := []any{
		dbTimeValue(event.Timestamp),
		event.PrincipalSource,
		event.PrincipalID,
		event.PrincipalUsername,
		event.PrincipalEmail,
		event.SessionID,
		event.RequestID,
		event.RemoteAddress,
		event.EffectiveGroupID,
		event.Capability,
		event.DecisionCode,
		event.DecisionReason,
		event.ClusterID,
		event.ClusterName,
		event.Operation,
		event.TargetType,
		event.TargetName,
		event.RequestJSON,
		event.Success,
		event.ErrorMessage,
	}
	var id int64
	if err := queryer.QueryRowContext(ctx, query+" RETURNING id", args...).Scan(&id); err != nil {
		return 0, fmt.Errorf("record audit event: %w", err)
	}
	return id, nil
}

func (s *Store) ListAuditEvents(ctx context.Context, limit int) ([]AuditEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT id, timestamp, cluster_id, cluster_name,
       principal_source, principal_id, principal_username, principal_email,
       session_id, request_id, remote_address, effective_group_id,
       capability, decision_code, decision_reason,
       operation, target_type, target_name, request_json, success, error_message
FROM audit_events
ORDER BY id DESC
LIMIT %s
`, placeholder(1)), limit)
	if err != nil {
		return nil, fmt.Errorf("list audit events: %w", err)
	}
	defer rows.Close()

	var events []AuditEvent
	for rows.Next() {
		var event AuditEvent
		var timestamp any
		var success any
		if err := rows.Scan(
			&event.ID,
			&timestamp,
			&event.ClusterID,
			&event.ClusterName,
			&event.PrincipalSource,
			&event.PrincipalID,
			&event.PrincipalUsername,
			&event.PrincipalEmail,
			&event.SessionID,
			&event.RequestID,
			&event.RemoteAddress,
			&event.EffectiveGroupID,
			&event.Capability,
			&event.DecisionCode,
			&event.DecisionReason,
			&event.Operation,
			&event.TargetType,
			&event.TargetName,
			&event.RequestJSON,
			&success,
			&event.ErrorMessage,
		); err != nil {
			return nil, fmt.Errorf("scan audit event: %w", err)
		}
		event.Timestamp = parseDBTime(timestamp)
		event.Success = dbBool(success)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate audit events: %w", err)
	}
	return events, nil
}
