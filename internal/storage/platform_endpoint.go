package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type PlatformEndpointKind string

const (
	PlatformSchemaRegistry PlatformEndpointKind = "schema_registry"
	PlatformKSQLDB         PlatformEndpointKind = "ksqldb"
	PlatformKafkaConnect   PlatformEndpointKind = "kafka_connect"
)

type PlatformEndpoint struct {
	ID, ClusterID, Name, URL, CredentialRef string
	TaskLogURLTemplate                      string
	Kind                                    PlatformEndpointKind
	Enabled, Default                        bool
	RequestTimeout                          time.Duration
	RowLimit                                int
	ByteLimit                               int64
	HealthStatus                            string
	HealthCheckedAt                         time.Time
	LastError                               string
	CreatedAt, UpdatedAt                    time.Time
}

const platformEndpointColumns = `id, cluster_id, kind, name, url, task_log_url_template, credential_ref, enabled, is_default,
request_timeout_ms, row_limit, byte_limit, health_status, health_checked_at, last_error, created_at, updated_at`

func (s *Store) ListPlatformEndpoints(ctx context.Context, clusterID string, kind PlatformEndpointKind) ([]PlatformEndpoint, error) {
	if err := validatePlatformEndpointScope(clusterID, kind); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+platformEndpointColumns+` FROM platform_endpoints
WHERE cluster_id = $1 AND kind = $2 ORDER BY is_default DESC, lower(name), id`, clusterID, kind)
	if err != nil {
		return nil, fmt.Errorf("list %s endpoints: %w", kind, err)
	}
	defer rows.Close()
	var endpoints []PlatformEndpoint
	for rows.Next() {
		endpoint, scanErr := scanPlatformEndpoint(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate %s endpoints: %w", kind, err)
	}
	return endpoints, nil
}

func (s *Store) GetPlatformEndpoint(ctx context.Context, id string) (PlatformEndpoint, error) {
	endpoint, err := scanPlatformEndpoint(s.db.QueryRowContext(ctx, `SELECT `+platformEndpointColumns+` FROM platform_endpoints WHERE id = $1`, strings.TrimSpace(id)))
	if err == sql.ErrNoRows {
		return PlatformEndpoint{}, ErrNotFound
	}
	if err != nil {
		return PlatformEndpoint{}, fmt.Errorf("get platform endpoint: %w", err)
	}
	return endpoint, nil
}

func (s *Store) UpsertPlatformEndpoint(ctx context.Context, endpoint PlatformEndpoint) error {
	if err := validatePlatformEndpoint(endpoint); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin platform endpoint save: %w", err)
	}
	defer tx.Rollback()
	if err := upsertPlatformEndpoint(ctx, tx, endpoint); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit platform endpoint %s: %w", endpoint.ID, err)
	}
	return nil
}

func upsertPlatformEndpoint(ctx context.Context, exec sqlExecutor, endpoint PlatformEndpoint) error {
	if err := validatePlatformEndpoint(endpoint); err != nil {
		return err
	}
	if endpoint.Default {
		if _, err := exec.ExecContext(ctx, `UPDATE platform_endpoints SET is_default = FALSE, updated_at = $1 WHERE cluster_id = $2 AND kind = $3 AND id <> $4`, dbTimeNow(), endpoint.ClusterID, endpoint.Kind, endpoint.ID); err != nil {
			return fmt.Errorf("clear platform endpoint default: %w", err)
		}
	}
	now := dbTimeNow()
	var checkedAt any
	if !endpoint.HealthCheckedAt.IsZero() {
		checkedAt = dbTimeValue(endpoint.HealthCheckedAt)
	}
	result, err := exec.ExecContext(ctx, `INSERT INTO platform_endpoints (`+platformEndpointColumns+`) VALUES
($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
ON CONFLICT(id) DO UPDATE SET cluster_id=excluded.cluster_id, kind=excluded.kind, name=excluded.name, url=excluded.url,
task_log_url_template=excluded.task_log_url_template, credential_ref=excluded.credential_ref, enabled=excluded.enabled, is_default=excluded.is_default,
request_timeout_ms=excluded.request_timeout_ms, row_limit=excluded.row_limit, byte_limit=excluded.byte_limit,
health_status=excluded.health_status, health_checked_at=excluded.health_checked_at, last_error=excluded.last_error, updated_at=excluded.updated_at
WHERE platform_endpoints.cluster_id=excluded.cluster_id AND platform_endpoints.kind=excluded.kind`,
		endpoint.ID, endpoint.ClusterID, endpoint.Kind, endpoint.Name, endpoint.URL, endpoint.TaskLogURLTemplate, endpoint.CredentialRef, endpoint.Enabled, endpoint.Default,
		endpoint.RequestTimeout.Milliseconds(), endpoint.RowLimit, endpoint.ByteLimit, normalizedHealth(endpoint.HealthStatus), checkedAt, endpoint.LastError, now, now)
	if err != nil {
		return fmt.Errorf("upsert platform endpoint %s: %w", endpoint.ID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read platform endpoint %s save result: %w", endpoint.ID, err)
	}
	if affected == 0 {
		return fmt.Errorf("platform endpoint %s belongs to another cluster or kind", endpoint.ID)
	}
	return nil
}

func (s *Store) DeletePlatformEndpoint(ctx context.Context, id string) error {
	return deletePlatformEndpoint(ctx, s.db, id)
}

func deletePlatformEndpoint(ctx context.Context, exec sqlExecutor, id string) error {
	result, err := exec.ExecContext(ctx, `DELETE FROM platform_endpoints WHERE id = $1`, strings.TrimSpace(id))
	if err != nil {
		return fmt.Errorf("delete platform endpoint: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read deleted endpoint count: %w", err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) UpdatePlatformEndpointHealth(ctx context.Context, id string, online bool, errorMessage string) error {
	status := "offline"
	if online {
		status = "online"
		errorMessage = ""
	}
	if len(errorMessage) > 512 {
		errorMessage = errorMessage[:512]
	}
	result, err := s.db.ExecContext(ctx, `UPDATE platform_endpoints
SET health_status=$1, health_checked_at=$2, last_error=$3, updated_at=$2 WHERE id=$4`, status, dbTimeNow(), errorMessage, strings.TrimSpace(id))
	if err != nil {
		return fmt.Errorf("update platform endpoint health: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read endpoint health update count: %w", err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) GetSessionPlatformEndpoint(ctx context.Context, sessionID, clusterID string, kind PlatformEndpointKind) (PlatformEndpoint, error) {
	if strings.TrimSpace(sessionID) == "" {
		return PlatformEndpoint{}, fmt.Errorf("session id is required")
	}
	if err := validatePlatformEndpointScope(clusterID, kind); err != nil {
		return PlatformEndpoint{}, err
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+prefixedPlatformColumns("endpoint")+` FROM platform_endpoints endpoint
LEFT JOIN session_platform_endpoint_selections selection ON selection.endpoint_id=endpoint.id AND selection.session_id=$1 AND selection.cluster_id=$2 AND selection.kind=$3
WHERE endpoint.cluster_id=$2 AND endpoint.kind=$3 AND endpoint.enabled=TRUE
ORDER BY (selection.endpoint_id IS NOT NULL) DESC, endpoint.is_default DESC, lower(endpoint.name), endpoint.id LIMIT 1`, sessionID, clusterID, kind)
	endpoint, err := scanPlatformEndpoint(row)
	if err == sql.ErrNoRows {
		return PlatformEndpoint{}, ErrNotFound
	}
	if err != nil {
		return PlatformEndpoint{}, fmt.Errorf("get session %s endpoint: %w", kind, err)
	}
	return endpoint, nil
}

func (s *Store) GetDefaultPlatformEndpoint(ctx context.Context, clusterID string, kind PlatformEndpointKind) (PlatformEndpoint, error) {
	if err := validatePlatformEndpointScope(clusterID, kind); err != nil {
		return PlatformEndpoint{}, err
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+platformEndpointColumns+` FROM platform_endpoints
WHERE cluster_id=$1 AND kind=$2 AND enabled=TRUE ORDER BY is_default DESC, lower(name), id LIMIT 1`, clusterID, kind)
	endpoint, err := scanPlatformEndpoint(row)
	if err == sql.ErrNoRows {
		return PlatformEndpoint{}, ErrNotFound
	}
	if err != nil {
		return PlatformEndpoint{}, fmt.Errorf("get default %s endpoint: %w", kind, err)
	}
	return endpoint, nil
}

func (s *Store) SelectSessionPlatformEndpointWithAudit(ctx context.Context, sessionID, clusterID string, kind PlatformEndpointKind, endpointID string, event AuditEvent) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("session id is required")
	}
	if err := validatePlatformEndpointScope(clusterID, kind); err != nil {
		return err
	}
	return s.withAudit(ctx, "select session platform endpoint", event, func(tx *sql.Tx) error {
		var enabled bool
		if err := tx.QueryRowContext(ctx, `SELECT enabled FROM platform_endpoints WHERE id=$1 AND cluster_id=$2 AND kind=$3`, endpointID, clusterID, kind).Scan(&enabled); err == sql.ErrNoRows {
			return ErrNotFound
		} else if err != nil {
			return fmt.Errorf("load selected endpoint: %w", err)
		}
		if !enabled {
			return fmt.Errorf("platform endpoint is disabled")
		}
		now := dbTimeNow()
		_, err := tx.ExecContext(ctx, `INSERT INTO session_platform_endpoint_selections(session_id,cluster_id,kind,endpoint_id,principal_source,principal_id,created_at,updated_at)
VALUES($1,$2,$3,$4,$5,$6,$7,$7) ON CONFLICT(session_id,cluster_id,kind) DO UPDATE SET endpoint_id=excluded.endpoint_id,
principal_source=excluded.principal_source, principal_id=excluded.principal_id, updated_at=excluded.updated_at`, sessionID, clusterID, kind, endpointID, event.PrincipalSource, event.PrincipalID, now)
		if err != nil {
			return fmt.Errorf("select session platform endpoint: %w", err)
		}
		return nil
	})
}

type platformEndpointScanner interface{ Scan(...any) error }

func scanPlatformEndpoint(scanner platformEndpointScanner) (PlatformEndpoint, error) {
	var endpoint PlatformEndpoint
	var enabled, isDefault any
	var timeoutMS int64
	var checkedAt, createdAt, updatedAt any
	err := scanner.Scan(&endpoint.ID, &endpoint.ClusterID, &endpoint.Kind, &endpoint.Name, &endpoint.URL, &endpoint.TaskLogURLTemplate, &endpoint.CredentialRef, &enabled, &isDefault,
		&timeoutMS, &endpoint.RowLimit, &endpoint.ByteLimit, &endpoint.HealthStatus, &checkedAt, &endpoint.LastError, &createdAt, &updatedAt)
	if err != nil {
		return PlatformEndpoint{}, err
	}
	endpoint.Enabled, endpoint.Default = dbBool(enabled), dbBool(isDefault)
	endpoint.RequestTimeout = time.Duration(timeoutMS) * time.Millisecond
	endpoint.HealthCheckedAt, endpoint.CreatedAt, endpoint.UpdatedAt = parseDBTime(checkedAt), parseDBTime(createdAt), parseDBTime(updatedAt)
	return endpoint, nil
}

func prefixedPlatformColumns(prefix string) string {
	parts := strings.Split(platformEndpointColumns, ",")
	for i, part := range parts {
		parts[i] = prefix + "." + strings.TrimSpace(part)
	}
	return strings.Join(parts, ", ")
}

func validatePlatformEndpoint(endpoint PlatformEndpoint) error {
	if strings.TrimSpace(endpoint.ID) == "" {
		return fmt.Errorf("platform endpoint id is required")
	}
	if err := validatePlatformEndpointScope(endpoint.ClusterID, endpoint.Kind); err != nil {
		return err
	}
	if strings.TrimSpace(endpoint.Name) == "" || strings.TrimSpace(endpoint.URL) == "" {
		return fmt.Errorf("platform endpoint name and URL are required")
	}
	if err := validatePlatformURL(string(endpoint.Kind), endpoint.URL); err != nil {
		return err
	}
	if err := ValidateTaskLogURLTemplate(endpoint.Kind, endpoint.TaskLogURLTemplate); err != nil {
		return err
	}
	if endpoint.RequestTimeout < 100*time.Millisecond || endpoint.RequestTimeout > 120*time.Second {
		return fmt.Errorf("platform endpoint timeout must be between 100ms and 120s")
	}
	if endpoint.RowLimit < 1 || endpoint.RowLimit > 500 || endpoint.ByteLimit < 1024 || endpoint.ByteLimit > 32<<20 {
		return fmt.Errorf("platform endpoint limits are invalid")
	}
	return nil
}

func ValidateTaskLogURLTemplate(kind PlatformEndpointKind, value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if kind != PlatformKafkaConnect {
		return fmt.Errorf("task log URL template is supported only for Kafka Connect endpoints")
	}
	if len(value) > 2048 || !strings.Contains(value, "{connector}") || !strings.Contains(value, "{task}") {
		return fmt.Errorf("task log URL template must contain {connector} and {task} and be at most 2048 characters")
	}
	sample := strings.NewReplacer("{connector}", "connector", "{task}", "0").Replace(value)
	if err := validatePlatformURL("task log", sample); err != nil {
		return fmt.Errorf("invalid task log URL template: %w", err)
	}
	return nil
}

func validatePlatformEndpointScope(clusterID string, kind PlatformEndpointKind) error {
	if strings.TrimSpace(clusterID) == "" {
		return fmt.Errorf("cluster id is required")
	}
	switch kind {
	case PlatformSchemaRegistry, PlatformKSQLDB, PlatformKafkaConnect:
		return nil
	default:
		return fmt.Errorf("unsupported platform endpoint kind %q", kind)
	}
}

func normalizedHealth(value string) string {
	switch value {
	case "online", "offline":
		return value
	default:
		return "unknown"
	}
}
