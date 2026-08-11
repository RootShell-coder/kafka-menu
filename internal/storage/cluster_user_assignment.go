package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type ClusterUserAssignment struct {
	PrincipalSource string
	PrincipalID     string
	ClusterID       string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

func (s *Store) AssignClusterUser(ctx context.Context, assignment ClusterUserAssignment) error {
	return assignClusterUser(ctx, s.db, assignment)
}

func assignClusterUser(ctx context.Context, exec sqlExecutor, assignment ClusterUserAssignment) error {
	if err := validateClusterUserAssignment(assignment); err != nil {
		return err
	}
	now := dbTimeNow()
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO cluster_user_assignments(principal_source, principal_id, cluster_id, created_at, updated_at)
VALUES (%s)
ON CONFLICT(principal_source, principal_id, cluster_id) DO UPDATE SET updated_at = excluded.updated_at
`, placeholders(5)), assignment.PrincipalSource, assignment.PrincipalID, assignment.ClusterID, now, now)
	if err != nil {
		return fmt.Errorf("assign user to cluster: %w", err)
	}
	return nil
}

func (s *Store) ListClusterUserAssignments(ctx context.Context, clusterID string) ([]ClusterUserAssignment, error) {
	if strings.TrimSpace(clusterID) == "" {
		return nil, fmt.Errorf("cluster id is required")
	}
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`
SELECT principal_source, principal_id, cluster_id, created_at, updated_at
FROM cluster_user_assignments WHERE cluster_id = %s
ORDER BY principal_source, principal_id
`, placeholder(1)), clusterID)
	if err != nil {
		return nil, fmt.Errorf("list cluster user assignments: %w", err)
	}
	defer rows.Close()
	assignments := make([]ClusterUserAssignment, 0)
	for rows.Next() {
		assignment, err := scanClusterUserAssignment(rows)
		if err != nil {
			return nil, err
		}
		assignments = append(assignments, assignment)
	}
	return assignments, rows.Err()
}

func (s *Store) DeleteClusterUserAssignment(ctx context.Context, source, principalID, clusterID string) error {
	return deleteClusterUserAssignment(ctx, s.db, source, principalID, clusterID)
}

func deleteClusterUserAssignment(ctx context.Context, exec sqlExecutor, source, principalID, clusterID string) error {
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`
DELETE FROM cluster_user_assignments
WHERE principal_source = %s AND principal_id = %s AND cluster_id = %s
`, placeholder(1), placeholder(2), placeholder(3)), strings.TrimSpace(source), strings.TrimSpace(principalID), strings.TrimSpace(clusterID))
	if err != nil {
		return fmt.Errorf("delete cluster user assignment: %w", err)
	}
	return requireAffected(result, "cluster user assignment", clusterID)
}

func (s *Store) AssignClusterUserWithAudit(ctx context.Context, assignment ClusterUserAssignment, event AuditEvent) error {
	return s.withAudit(ctx, "assign cluster user", event, func(tx *sql.Tx) error {
		return assignClusterUser(ctx, tx, assignment)
	})
}

func (s *Store) DeleteClusterUserAssignmentWithAudit(ctx context.Context, source, principalID, clusterID string, event AuditEvent) error {
	return s.withAudit(ctx, "delete cluster user assignment", event, func(tx *sql.Tx) error {
		if err := deleteClusterUserAssignment(ctx, tx, source, principalID, clusterID); err != nil {
			return err
		}
		return clearPrincipalClusterSessions(ctx, tx, source, principalID, clusterID)
	})
}

func validateClusterUserAssignment(assignment ClusterUserAssignment) error {
	if strings.TrimSpace(assignment.PrincipalSource) == "" || strings.TrimSpace(assignment.PrincipalID) == "" {
		return fmt.Errorf("assignment principal is required")
	}
	if strings.TrimSpace(assignment.ClusterID) == "" {
		return fmt.Errorf("cluster id is required")
	}
	return nil
}

type clusterUserAssignmentScanner interface{ Scan(...any) error }

func scanClusterUserAssignment(scanner clusterUserAssignmentScanner) (ClusterUserAssignment, error) {
	var assignment ClusterUserAssignment
	var createdAt, updatedAt any
	if err := scanner.Scan(&assignment.PrincipalSource, &assignment.PrincipalID, &assignment.ClusterID, &createdAt, &updatedAt); err != nil {
		if err == sql.ErrNoRows {
			return ClusterUserAssignment{}, ErrNotFound
		}
		return ClusterUserAssignment{}, err
	}
	assignment.CreatedAt = parseDBTime(createdAt)
	assignment.UpdatedAt = parseDBTime(updatedAt)
	return assignment, nil
}
