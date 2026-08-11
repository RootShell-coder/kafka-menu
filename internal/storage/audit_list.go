package storage

import (
	"context"
	"fmt"
	"strings"
)

func (s *Store) ListAuditEventsPage(ctx context.Context, request AuditListRequest) (AuditListPage, error) {
	if request.Limit < 1 || request.Limit > 500 {
		request.Limit = 100
	}
	conditions, args := auditListConditions(request, false)
	countQuery := "SELECT COUNT(*) FROM audit_events" + auditWhere(conditions)
	var total int
	if err := s.db.QueryRowContext(ctx, countQuery, args...).Scan(&total); err != nil {
		return AuditListPage{}, fmt.Errorf("count audit events: %w", err)
	}

	conditions, args = auditListConditions(request, true)
	args = append(args, request.Limit+1)
	order := "ASC"
	if request.Descending {
		order = "DESC"
	}
	query := `SELECT id, timestamp, cluster_id, cluster_name,
       principal_source, principal_id, principal_username, principal_email,
       session_id, request_id, remote_address, effective_group_id,
       capability, decision_code, decision_reason,
       operation, target_type, target_name, request_json, success, error_message
FROM audit_events` + auditWhere(conditions) + fmt.Sprintf(" ORDER BY id %s LIMIT %s", order, placeholder(len(args)))
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return AuditListPage{}, fmt.Errorf("list audit event page: %w", err)
	}
	defer rows.Close()

	events := make([]AuditEvent, 0, request.Limit+1)
	for rows.Next() {
		event, err := scanAuditEvent(rows)
		if err != nil {
			return AuditListPage{}, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return AuditListPage{}, fmt.Errorf("iterate audit event page: %w", err)
	}
	page := AuditListPage{Events: events, Total: total}
	if len(page.Events) > request.Limit {
		page.Events = page.Events[:request.Limit]
		page.NextCursorID = page.Events[len(page.Events)-1].ID
	}
	return page, nil
}

type auditRowScanner interface{ Scan(...any) error }

func scanAuditEvent(row auditRowScanner) (AuditEvent, error) {
	var event AuditEvent
	var timestamp, success any
	if err := row.Scan(&event.ID, &timestamp, &event.ClusterID, &event.ClusterName,
		&event.PrincipalSource, &event.PrincipalID, &event.PrincipalUsername, &event.PrincipalEmail,
		&event.SessionID, &event.RequestID, &event.RemoteAddress, &event.EffectiveGroupID,
		&event.Capability, &event.DecisionCode, &event.DecisionReason,
		&event.Operation, &event.TargetType, &event.TargetName, &event.RequestJSON, &success, &event.ErrorMessage); err != nil {
		return AuditEvent{}, fmt.Errorf("scan audit event: %w", err)
	}
	event.Timestamp = parseDBTime(timestamp)
	event.Success = dbBool(success)
	return event, nil
}

func auditListConditions(request AuditListRequest, cursor bool) ([]string, []any) {
	var conditions []string
	var args []any
	addText := func(value, expression string) {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			return
		}
		args = append(args, "%"+value+"%")
		conditions = append(conditions, fmt.Sprintf("LOWER(%s) LIKE %s", expression, placeholder(len(args))))
	}
	addText(request.Filter, "CONCAT_WS(' ', principal_source, principal_id, principal_username, principal_email, cluster_id, cluster_name, operation, target_type, target_name, decision_code, error_message)")
	addText(request.Principal, "CONCAT_WS(' ', principal_source, principal_id, principal_username, principal_email)")
	addText(request.Cluster, "CONCAT_WS(' ', cluster_id, cluster_name)")
	addText(request.Operation, "operation")
	if request.Result == "success" || request.Result == "failure" {
		args = append(args, request.Result == "success")
		conditions = append(conditions, fmt.Sprintf("success = %s", placeholder(len(args))))
	}
	if !request.From.IsZero() {
		args = append(args, dbTimeValue(request.From))
		conditions = append(conditions, fmt.Sprintf("timestamp >= %s", placeholder(len(args))))
	}
	if !request.To.IsZero() {
		args = append(args, dbTimeValue(request.To))
		conditions = append(conditions, fmt.Sprintf("timestamp <= %s", placeholder(len(args))))
	}
	if cursor && request.CursorID > 0 {
		args = append(args, request.CursorID)
		operator := ">"
		if request.Descending {
			operator = "<"
		}
		conditions = append(conditions, fmt.Sprintf("id %s %s", operator, placeholder(len(args))))
	}
	return conditions, args
}

func auditWhere(conditions []string) string {
	if len(conditions) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(conditions, " AND ")
}
