package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type IdentityPrincipal struct {
	Source      string
	ID          string
	Username    string
	Email       string
	CreatedAt   time.Time
	LastSeenAt  time.Time
	SuspendedAt time.Time
}

func (s *Store) UpsertIdentityPrincipal(ctx context.Context, principal IdentityPrincipal) error {
	principal.Source = strings.TrimSpace(principal.Source)
	principal.ID = strings.TrimSpace(principal.ID)
	principal.Username = strings.TrimSpace(principal.Username)
	principal.Email = strings.ToLower(strings.TrimSpace(principal.Email))
	if principal.Source == "" || principal.ID == "" {
		return fmt.Errorf("principal source and id are required")
	}
	if strings.HasPrefix(principal.Source, "oidc:") && principal.Email == "" {
		return ErrIdentityEmailRequired
	}
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO identity_principals (
    principal_source, principal_id, username, email, created_at, last_seen_at
) VALUES (%s)
ON CONFLICT(principal_source, principal_id) DO UPDATE SET
    username = excluded.username,
	 email = excluded.email,
    last_seen_at = excluded.last_seen_at
`, placeholders(6)), principal.Source, principal.ID, principal.Username, principal.Email, now, now)
	if err != nil {
		var postgresError *pgconn.PgError
		if errors.As(err, &postgresError) && postgresError.Code == "23505" && postgresError.ConstraintName == "identity_principals_oidc_email_unique" {
			return ErrIdentityEmailConflict
		}
		return fmt.Errorf("upsert identity principal %s/%s: %w", principal.Source, principal.ID, err)
	}
	return nil
}

func (s *Store) ListIdentityPrincipals(ctx context.Context) ([]IdentityPrincipal, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT principal_source, principal_id, username, email, created_at, last_seen_at, suspended_at
FROM identity_principals
ORDER BY last_seen_at DESC, principal_source, principal_id`)
	if err != nil {
		return nil, fmt.Errorf("list identity principals: %w", err)
	}
	defer rows.Close()
	principals := make([]IdentityPrincipal, 0)
	for rows.Next() {
		principal, err := scanIdentityPrincipal(rows)
		if err != nil {
			return nil, err
		}
		principals = append(principals, principal)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate identity principals: %w", err)
	}
	return principals, nil
}

func (s *Store) GetIdentityPrincipal(ctx context.Context, source, principalID string) (IdentityPrincipal, error) {
	return scanIdentityPrincipal(s.db.QueryRowContext(ctx, `
SELECT principal_source, principal_id, username, email, created_at, last_seen_at, suspended_at
FROM identity_principals WHERE principal_source=$1 AND principal_id=$2`, strings.TrimSpace(source), strings.TrimSpace(principalID)))
}

func (s *Store) SetIdentityPrincipalSuspendedWithAudit(ctx context.Context, source, principalID string, suspended bool, event AuditEvent) error {
	source, principalID = strings.TrimSpace(source), strings.TrimSpace(principalID)
	if source == "" || principalID == "" {
		return fmt.Errorf("principal source and id are required")
	}
	return s.withAudit(ctx, "audited identity principal status", event, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE identity_principals SET suspended_at=CASE WHEN $3 THEN now() ELSE NULL END WHERE principal_source=$1 AND principal_id=$2`, source, principalID, suspended)
		if err != nil {
			return fmt.Errorf("update identity principal status: %w", err)
		}
		if affected, _ := result.RowsAffected(); affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// DeleteIdentityPrincipalWithAudit removes only Kafka Menu's local identity
// record and access assignments. The upstream Keycloak account is untouched.
func (s *Store) DeleteIdentityPrincipalWithAudit(ctx context.Context, source, principalID string, event AuditEvent) error {
	source, principalID = strings.TrimSpace(source), strings.TrimSpace(principalID)
	if source == "" || principalID == "" {
		return fmt.Errorf("principal source and id are required")
	}
	return s.withAudit(ctx, "audited identity principal delete", event, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM app_user_group_assignments WHERE principal_source=$1 AND principal_id=$2`, source, principalID); err != nil {
			return fmt.Errorf("delete principal role assignments: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM cluster_user_assignments WHERE principal_source=$1 AND principal_id=$2`, source, principalID); err != nil {
			return fmt.Errorf("delete principal cluster assignments: %w", err)
		}
		result, err := tx.ExecContext(ctx, `DELETE FROM identity_principals WHERE principal_source=$1 AND principal_id=$2`, source, principalID)
		if err != nil {
			return fmt.Errorf("delete identity principal: %w", err)
		}
		if affected, _ := result.RowsAffected(); affected == 0 {
			return ErrNotFound
		}
		return nil
	})
}

type identityPrincipalScanner interface {
	Scan(...any) error
}

func scanIdentityPrincipal(scanner identityPrincipalScanner) (IdentityPrincipal, error) {
	var principal IdentityPrincipal
	var createdAt, lastSeenAt, suspendedAt any
	if err := scanner.Scan(&principal.Source, &principal.ID, &principal.Username, &principal.Email, &createdAt, &lastSeenAt, &suspendedAt); err != nil {
		if err == sql.ErrNoRows {
			return IdentityPrincipal{}, ErrNotFound
		}
		return IdentityPrincipal{}, fmt.Errorf("scan identity principal: %w", err)
	}
	principal.CreatedAt = parseDBTime(createdAt)
	principal.LastSeenAt = parseDBTime(lastSeenAt)
	principal.SuspendedAt = parseDBTime(suspendedAt)
	return principal, nil
}
