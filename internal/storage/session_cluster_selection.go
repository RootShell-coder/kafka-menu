package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

func SessionClusterSelectionID(principalSource, sessionID string) string {
	return strings.TrimSpace(principalSource) + ":" + strings.TrimSpace(sessionID)
}

func (s *Store) GetSessionCluster(ctx context.Context, sessionID, defaultClusterID string) (Cluster, error) {
	if strings.TrimSpace(sessionID) == "" {
		return Cluster{}, fmt.Errorf("session id is required")
	}
	row := s.db.QueryRowContext(ctx, fmt.Sprintf(`
SELECT `+clusterSelectColumnsC+`
FROM session_cluster_selections selection
JOIN clusters c ON c.id = selection.cluster_id
WHERE selection.session_id = %s AND c.enabled = true
`, placeholder(1)), sessionID)
	cluster, err := scanCluster(row)
	if err == nil {
		return cluster, nil
	}
	if err != sql.ErrNoRows {
		return Cluster{}, fmt.Errorf("get session cluster: %w", err)
	}
	cluster, err = firstEnabledCluster(ctx, s.db, defaultClusterID)
	if err != nil {
		return Cluster{}, fmt.Errorf("select default session cluster: %w", err)
	}
	return cluster, nil
}

func (s *Store) SelectSessionClusterWithAudit(ctx context.Context, sessionID, clusterID string, event AuditEvent) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("session id is required")
	}
	if strings.TrimSpace(clusterID) == "" {
		return fmt.Errorf("cluster id is required")
	}
	return s.withAudit(ctx, "select session cluster", event, func(tx *sql.Tx) error {
		cluster, err := getCluster(ctx, tx, clusterID)
		if err != nil {
			return err
		}
		if !cluster.Enabled {
			return ErrClusterDisabled
		}
		_, err = tx.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO session_cluster_selections(session_id, cluster_id, principal_source, principal_id, created_at, updated_at)
VALUES (%s)
ON CONFLICT(session_id) DO UPDATE SET
    cluster_id = excluded.cluster_id,
    principal_source = excluded.principal_source,
    principal_id = excluded.principal_id,
    updated_at = excluded.updated_at
`, placeholders(6)), sessionID, clusterID, event.PrincipalSource, event.PrincipalID, dbTimeNow(), dbTimeNow())
		if err != nil {
			return fmt.Errorf("select session cluster: %w", err)
		}
		return nil
	})
}

func clearPrincipalClusterSessions(ctx context.Context, exec sqlExecutor, source, principalID, clusterID string) error {
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
DELETE FROM session_cluster_selections
WHERE principal_source = %s AND principal_id = %s AND cluster_id = %s
`, placeholder(1), placeholder(2), placeholder(3)), source, principalID, clusterID)
	if err != nil {
		return fmt.Errorf("clear principal cluster sessions: %w", err)
	}
	return nil
}

func (s *Store) ClearSessionCluster(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("session id is required")
	}
	_, err := s.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM session_cluster_selections WHERE session_id = %s`, placeholder(1)), sessionID)
	if err != nil {
		return fmt.Errorf("clear session cluster: %w", err)
	}
	return nil
}
