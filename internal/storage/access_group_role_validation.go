package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

func validateAssignableAccessRoles(ctx context.Context, exec sqlQueryExecutor, group AccessGroup) error {
	for _, binding := range group.RoleBindings {
		var archived bool
		err := exec.QueryRowContext(ctx, `SELECT archived_at IS NOT NULL FROM app_roles WHERE id=$1`, binding.RoleID).Scan(&archived)
		if err == sql.ErrNoRows {
			return fmt.Errorf("access role %s was not found", binding.RoleID)
		}
		if err != nil {
			return fmt.Errorf("load access role %s: %w", binding.RoleID, err)
		}
		if !archived {
			continue
		}
		selector, err := json.Marshal([]map[string]string{{"role_id": binding.RoleID}})
		if err != nil {
			return err
		}
		var alreadyBound bool
		err = exec.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM app_groups WHERE id=$1 AND role_bindings_json @> $2::jsonb)`, group.ID, string(selector)).Scan(&alreadyBound)
		if err != nil {
			return fmt.Errorf("check archived access role binding %s: %w", binding.RoleID, err)
		}
		if !alreadyBound {
			return fmt.Errorf("access role %s is archived", binding.RoleID)
		}
	}
	return nil
}
