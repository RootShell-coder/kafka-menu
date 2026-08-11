package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

type AccessRole struct {
	ID, Name, Description, Kind string
	Permissions                 []AccessPermission
	ReadOnly                    bool
	DefinitionVersion           int
	ArchivedAt                  string
	CreatedAt, UpdatedAt        string
}

type AccessPermission struct {
	Resource string `json:"resource"`
	Action   string `json:"action"`
}

type AccessRoleUsage struct {
	RoleSetIDs []string
}

func (s *Store) UpsertAccessRole(ctx context.Context, role AccessRole) error {
	return upsertAccessRole(ctx, s.db, role)
}

func upsertAccessRole(ctx context.Context, exec sqlExecutor, role AccessRole) error {
	if err := validateAccessRole(role); err != nil {
		return err
	}
	body, err := json.Marshal(role.Permissions)
	if err != nil {
		return fmt.Errorf("encode access role permissions: %w", err)
	}
	now := dbTimeNow()
	result, err := exec.ExecContext(ctx, `INSERT INTO app_roles
    (id,name,description,kind,permissions_json,readonly,definition_version,archived_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,$6,1,NULL,$7,$8)
ON CONFLICT(id) DO UPDATE SET name=excluded.name,description=excluded.description,
permissions_json=excluded.permissions_json,definition_version=app_roles.definition_version+1,
updated_at=excluded.updated_at
WHERE app_roles.kind='custom' AND app_roles.readonly=false AND app_roles.archived_at IS NULL
AND ($9=0 OR app_roles.definition_version=$9)`,
		role.ID, role.Name, role.Description, role.Kind, string(body), role.ReadOnly, now, now, role.DefinitionVersion)
	if err != nil {
		return fmt.Errorf("upsert access role %s: %w", role.ID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read access role upsert result %s: %w", role.ID, err)
	}
	if affected == 0 {
		var currentVersion int
		if query, ok := exec.(sqlQueryExecutor); ok {
			err := query.QueryRowContext(ctx, `SELECT definition_version FROM app_roles
WHERE id=$1 AND kind='custom' AND readonly=false AND archived_at IS NULL`, role.ID).Scan(&currentVersion)
			if err == nil && role.DefinitionVersion > 0 && currentVersion != role.DefinitionVersion {
				return ErrAccessDefinitionConflict
			}
		}
		return ErrAccessRoleImmutable
	}
	if _, err := exec.ExecContext(ctx, `INSERT INTO app_role_versions
    (role_id,version,name,description,permissions_json,recorded_at)
SELECT id,definition_version,name,description,permissions_json,updated_at
FROM app_roles WHERE id=$1 ON CONFLICT(role_id,version) DO NOTHING`, role.ID); err != nil {
		return fmt.Errorf("record access role %s version: %w", role.ID, err)
	}
	return nil
}

func (s *Store) ListAccessRoles(ctx context.Context) ([]AccessRole, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,name,description,kind,permissions_json,readonly,definition_version,archived_at,created_at,updated_at FROM app_roles ORDER BY archived_at NULLS FIRST,lower(name),id`)
	if err != nil {
		return nil, fmt.Errorf("list access roles: %w", err)
	}
	defer rows.Close()
	var roles []AccessRole
	for rows.Next() {
		role, err := scanAccessRole(rows)
		if err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate access roles: %w", err)
	}
	return roles, nil
}

func (s *Store) GetAccessRole(ctx context.Context, id string) (AccessRole, error) {
	role, err := scanAccessRole(s.db.QueryRowContext(ctx, `SELECT id,name,description,kind,permissions_json,readonly,definition_version,archived_at,created_at,updated_at FROM app_roles WHERE id=$1`, id))
	if err == sql.ErrNoRows {
		return AccessRole{}, ErrNotFound
	}
	return role, err
}

func (s *Store) DeleteAccessRole(ctx context.Context, id string) error {
	return deleteAccessRole(ctx, s.db, id)
}

func (s *Store) GetAccessRoleUsage(ctx context.Context, id string) (AccessRoleUsage, error) {
	selector, err := json.Marshal([]map[string]string{{"role_id": id}})
	if err != nil {
		return AccessRoleUsage{}, fmt.Errorf("encode access role binding selector: %w", err)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM app_groups WHERE role_bindings_json @> $1::jsonb ORDER BY lower(name),id`, string(selector))
	if err != nil {
		return AccessRoleUsage{}, fmt.Errorf("list access role usage %s: %w", id, err)
	}
	defer rows.Close()
	usage := AccessRoleUsage{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return AccessRoleUsage{}, err
		}
		usage.RoleSetIDs = append(usage.RoleSetIDs, id)
	}
	return usage, rows.Err()
}

func archiveAccessRole(ctx context.Context, exec sqlExecutor, id string) error {
	result, err := exec.ExecContext(ctx, `UPDATE app_roles SET archived_at=now(),updated_at=now() WHERE id=$1 AND kind='custom' AND readonly=false AND archived_at IS NULL`, id)
	if err != nil {
		return fmt.Errorf("archive access role %s: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func deleteAccessRole(ctx context.Context, exec sqlQueryExecutor, id string) error {
	var bindings int
	selector, err := json.Marshal([]map[string]string{{"role_id": id}})
	if err != nil {
		return fmt.Errorf("encode access role binding selector: %w", err)
	}
	if err := exec.QueryRowContext(ctx, `SELECT COUNT(*) FROM app_groups WHERE role_bindings_json @> $1::jsonb`, string(selector)).Scan(&bindings); err != nil {
		return fmt.Errorf("check access role bindings %s: %w", id, err)
	}
	if bindings > 0 {
		return ErrAccessRoleInUse
	}
	result, err := exec.ExecContext(ctx, `DELETE FROM app_roles WHERE id=$1 AND kind='custom' AND readonly=false`, id)
	if err != nil {
		return fmt.Errorf("delete access role %s: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

type accessRoleScanner interface{ Scan(...any) error }

func scanAccessRole(scanner accessRoleScanner) (AccessRole, error) {
	var role AccessRole
	var body string
	var readonly any
	var archivedAt sql.NullTime
	if err := scanner.Scan(&role.ID, &role.Name, &role.Description, &role.Kind, &body, &readonly, &role.DefinitionVersion, &archivedAt, &role.CreatedAt, &role.UpdatedAt); err != nil {
		return AccessRole{}, err
	}
	if err := json.Unmarshal([]byte(body), &role.Permissions); err != nil {
		return AccessRole{}, fmt.Errorf("decode access role %s permissions: %w", role.ID, err)
	}
	role.ReadOnly = dbBool(readonly)
	if archivedAt.Valid {
		role.ArchivedAt = archivedAt.Time.UTC().Format(time.RFC3339Nano)
	}
	return role, nil
}

func validateAccessRole(role AccessRole) error {
	if strings.TrimSpace(role.ID) == "" || strings.TrimSpace(role.Name) == "" {
		return fmt.Errorf("access role id and name are required")
	}
	if role.Kind != "builtin" && role.Kind != "custom" {
		return fmt.Errorf("access role kind must be builtin or custom")
	}
	if role.Kind == "builtin" && !role.ReadOnly {
		return fmt.Errorf("builtin access role must be readonly")
	}
	if role.Kind == "custom" && role.ReadOnly {
		return fmt.Errorf("custom access role cannot be readonly")
	}
	for _, permission := range role.Permissions {
		if strings.TrimSpace(permission.Resource) == "" || strings.TrimSpace(permission.Action) == "" {
			return fmt.Errorf("access role permission resource and action are required")
		}
	}
	return nil
}
