package storage

import (
	"context"
	"encoding/json"
	"fmt"
)

func (s *Store) ReconcileBuiltinAccessRoles(ctx context.Context, roles []AccessRole) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin builtin access role reconciliation: %w", err)
	}
	defer tx.Rollback()

	for _, role := range roles {
		if role.Kind != "builtin" || !role.ReadOnly || role.DefinitionVersion <= 0 {
			return fmt.Errorf("invalid builtin access role definition %q", role.ID)
		}
		if err := validateAccessRole(role); err != nil {
			return err
		}
		permissions, err := json.Marshal(role.Permissions)
		if err != nil {
			return fmt.Errorf("encode builtin access role %s: %w", role.ID, err)
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO app_roles
    (id,name,description,kind,permissions_json,readonly,definition_version,archived_at,created_at,updated_at)
VALUES ($1,$2,$3,'builtin',$4,true,$5,NULL,now(),now())
ON CONFLICT(id) DO UPDATE SET
    name=excluded.name,
    description=excluded.description,
    permissions_json=excluded.permissions_json,
    readonly=true,
    definition_version=excluded.definition_version,
    archived_at=NULL,
    updated_at=now()
WHERE app_roles.kind='builtin' AND app_roles.definition_version <= excluded.definition_version`,
			role.ID, role.Name, role.Description, string(permissions), role.DefinitionVersion)
		if err != nil {
			return fmt.Errorf("reconcile builtin access role %s: %w", role.ID, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read builtin access role reconciliation %s: %w", role.ID, err)
		}
		if affected == 0 {
			var kind string
			var version int
			if err := tx.QueryRowContext(ctx, `SELECT kind,definition_version FROM app_roles WHERE id=$1`, role.ID).Scan(&kind, &version); err != nil {
				return fmt.Errorf("inspect builtin access role conflict %s: %w", role.ID, err)
			}
			if kind != "builtin" {
				return fmt.Errorf("builtin access role %s conflicts with custom role", role.ID)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit builtin access role reconciliation: %w", err)
	}
	return nil
}
