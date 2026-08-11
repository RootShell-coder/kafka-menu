package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

const accessGroupKindCustom = "custom"

type AccessGroup struct {
	ID                string
	Name              string
	Description       string
	Kind              string
	OwnerSource       string
	OwnerID           string
	ReadOnly          bool
	DefinitionVersion int
	RoleBindings      []AccessRoleBinding
	CreatedAt         string
	UpdatedAt         string
}

type AccessRoleBinding struct {
	RoleID           string   `json:"role_id"`
	ClusterPatterns  []string `json:"cluster_patterns,omitempty"`
	ResourcePatterns []string `json:"resource_patterns,omitempty"`
}

type UserGroupAssignment struct {
	PrincipalSource string
	PrincipalID     string
	GroupID         string
	CreatedAt       string
	UpdatedAt       string
}

func (s *Store) UpsertAccessGroup(ctx context.Context, group AccessGroup) error {
	return upsertAccessGroup(ctx, s.db, group)
}

func upsertAccessGroup(ctx context.Context, exec sqlQueryExecutor, group AccessGroup) error {
	group = normalizeAccessGroup(group)
	if err := validateAccessGroup(group); err != nil {
		return err
	}
	if err := validateAssignableAccessRoles(ctx, exec, group); err != nil {
		return err
	}
	now := dbTimeNow()

	bindingsJSON, err := marshalAccessRoleBindings(group.RoleBindings)
	if err != nil {
		return err
	}
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO app_groups (
    id, name, description, kind, owner_source, owner_id, role_bindings_json, readonly, definition_version, created_at, updated_at
) VALUES (%s)
ON CONFLICT(id) DO UPDATE SET
    name = excluded.name,
    description = excluded.description,
	role_bindings_json = excluded.role_bindings_json,
    readonly = excluded.readonly,
    definition_version = app_groups.definition_version + 1,
    updated_at = excluded.updated_at
WHERE app_groups.kind='custom' AND app_groups.readonly=false
AND (`+placeholder(12)+`=0 OR app_groups.definition_version=`+placeholder(12)+`)
`, placeholders(11)),
		group.ID,
		group.Name,
		group.Description,
		group.Kind,
		group.OwnerSource,
		group.OwnerID,
		bindingsJSON,
		group.ReadOnly,
		1,
		now,
		now,
		group.DefinitionVersion,
	)
	if err != nil {
		return fmt.Errorf("upsert access group %s: %w", group.ID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read access group upsert result %s: %w", group.ID, err)
	}
	if affected == 0 {
		var currentVersion int
		err := exec.QueryRowContext(ctx, `SELECT definition_version FROM app_groups
WHERE id=$1 AND kind='custom' AND readonly=false`, group.ID).Scan(&currentVersion)
		if err == nil && group.DefinitionVersion > 0 && currentVersion != group.DefinitionVersion {
			return ErrAccessDefinitionConflict
		}
		return fmt.Errorf("access Role Set is immutable")
	}
	if _, err := exec.ExecContext(ctx, `INSERT INTO app_group_versions
    (group_id,version,name,description,role_bindings_json,recorded_at)
SELECT id,definition_version,name,description,role_bindings_json,updated_at
FROM app_groups WHERE id=$1 ON CONFLICT(group_id,version) DO NOTHING`, group.ID); err != nil {
		return fmt.Errorf("record access group %s version: %w", group.ID, err)
	}
	return nil
}

func (s *Store) ListAccessGroups(ctx context.Context) ([]AccessGroup, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id, name, description, kind, owner_source, owner_id, role_bindings_json, readonly, definition_version, created_at, updated_at
FROM app_groups
ORDER BY `+caseInsensitiveOrder("name"))
	if err != nil {
		return nil, fmt.Errorf("list access groups: %w", err)
	}
	defer rows.Close()

	var groups []AccessGroup
	for rows.Next() {
		group, err := scanAccessGroup(rows)
		if err != nil {
			return nil, err
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate access groups: %w", err)
	}
	return groups, nil
}

func (s *Store) GetAccessGroup(ctx context.Context, id string) (AccessGroup, error) {
	row := s.db.QueryRowContext(ctx, fmt.Sprintf(`
SELECT id, name, description, kind, owner_source, owner_id, role_bindings_json, readonly, definition_version, created_at, updated_at
FROM app_groups
WHERE id = %s
`, placeholder(1)), id)

	group, err := scanAccessGroup(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return AccessGroup{}, ErrNotFound
		}
		return AccessGroup{}, err
	}
	return group, nil
}

func (s *Store) DeleteAccessGroup(ctx context.Context, id string) error {
	return deleteAccessGroup(ctx, s.db, id)
}

func deleteAccessGroup(ctx context.Context, exec sqlQueryExecutor, id string) error {
	if isBuiltinAccessGroupID(id) {
		return fmt.Errorf("builtin access group cannot be deleted")
	}
	var assignments int
	if err := exec.QueryRowContext(ctx, fmt.Sprintf(`
SELECT COUNT(*)
FROM app_user_group_assignments
WHERE group_id = %s
`, placeholder(1)), id).Scan(&assignments); err != nil {
		return fmt.Errorf("check access group assignments %s: %w", id, err)
	}
	if assignments > 0 {
		return fmt.Errorf("access group has user assignments")
	}
	result, err := exec.ExecContext(ctx, fmt.Sprintf(`DELETE FROM app_groups WHERE id = %s`, placeholder(1)), id)
	if err != nil {
		return fmt.Errorf("delete access group %s: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("delete access group %s: %w", id, err)
	}
	if affected == 0 {
		return ErrNotFound
	}
	return nil
}

func assignUserGroup(ctx context.Context, exec sqlExecutor, assignment UserGroupAssignment) error {
	if err := validateUserGroupAssignment(assignment); err != nil {
		return err
	}
	now := dbTimeNow()
	_, err := exec.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO app_user_group_assignments (
    principal_source, principal_id, group_id, created_at, updated_at
) VALUES (%s)
ON CONFLICT(principal_source, principal_id, group_id) DO UPDATE SET
	updated_at = excluded.updated_at
`, placeholders(5)),
		assignment.PrincipalSource,
		assignment.PrincipalID,
		assignment.GroupID,
		now,
		now,
	)
	if err != nil {
		return fmt.Errorf("assign user group %s/%s: %w", assignment.PrincipalSource, assignment.PrincipalID, err)
	}
	return nil
}

func (s *Store) ListUserGroupAssignments(ctx context.Context) ([]UserGroupAssignment, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT principal_source, principal_id, group_id, created_at, updated_at
FROM app_user_group_assignments
ORDER BY principal_source, principal_id`)
	if err != nil {
		return nil, fmt.Errorf("list user group assignments: %w", err)
	}
	defer rows.Close()

	var assignments []UserGroupAssignment
	for rows.Next() {
		assignment, err := scanUserGroupAssignment(rows)
		if err != nil {
			return nil, err
		}
		assignments = append(assignments, assignment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate user group assignments: %w", err)
	}
	return assignments, nil
}

func (s *Store) ListUserGroupAssignmentsForPrincipal(ctx context.Context, source, principalID string) ([]UserGroupAssignment, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT principal_source, principal_id, group_id, created_at, updated_at
FROM app_user_group_assignments WHERE principal_source=$1 AND principal_id=$2 ORDER BY group_id`, source, principalID)
	if err != nil {
		return nil, fmt.Errorf("list principal group assignments %s/%s: %w", source, principalID, err)
	}
	defer rows.Close()
	var assignments []UserGroupAssignment
	for rows.Next() {
		assignment, scanErr := scanUserGroupAssignment(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		assignments = append(assignments, assignment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate principal group assignments %s/%s: %w", source, principalID, err)
	}
	return assignments, nil
}

func (s *Store) DeleteUserGroupMembership(ctx context.Context, source, principalID, groupID string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM app_user_group_assignments WHERE principal_source=$1 AND principal_id=$2 AND group_id=$3`, source, principalID, groupID)
	if err != nil {
		return fmt.Errorf("delete user group membership %s/%s/%s: %w", source, principalID, groupID, err)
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

func replaceUserGroupAssignments(ctx context.Context, exec sqlExecutor, source, principalID string, groupIDs []string) error {
	if strings.TrimSpace(source) == "" || strings.TrimSpace(principalID) == "" {
		return fmt.Errorf("principal source and id are required")
	}
	if _, err := exec.ExecContext(ctx, `DELETE FROM app_user_group_assignments WHERE principal_source=$1 AND principal_id=$2`, source, principalID); err != nil {
		return fmt.Errorf("clear principal group assignments %s/%s: %w", source, principalID, err)
	}
	seen := make(map[string]struct{}, len(groupIDs))
	for _, groupID := range groupIDs {
		groupID = strings.TrimSpace(groupID)
		if groupID == "" {
			return fmt.Errorf("group id is required")
		}
		if _, exists := seen[groupID]; exists {
			continue
		}
		seen[groupID] = struct{}{}
		if err := assignUserGroup(ctx, exec, UserGroupAssignment{PrincipalSource: source, PrincipalID: principalID, GroupID: groupID}); err != nil {
			return err
		}
	}
	return nil
}

type accessGroupScanner interface {
	Scan(dest ...any) error
}

func scanAccessGroup(scanner accessGroupScanner) (AccessGroup, error) {
	var group AccessGroup
	var bindingsJSON string
	var readOnly any
	if err := scanner.Scan(
		&group.ID,
		&group.Name,
		&group.Description,
		&group.Kind,
		&group.OwnerSource,
		&group.OwnerID,
		&bindingsJSON,
		&readOnly,
		&group.DefinitionVersion,
		&group.CreatedAt,
		&group.UpdatedAt,
	); err != nil {
		return AccessGroup{}, err
	}
	group.ReadOnly = dbBool(readOnly)
	bindings, err := unmarshalAccessRoleBindings(bindingsJSON)
	if err != nil {
		return AccessGroup{}, fmt.Errorf("decode access group %s role bindings: %w", group.ID, err)
	}
	group.RoleBindings = bindings
	return group, nil
}

type userGroupAssignmentScanner interface {
	Scan(dest ...any) error
}

func scanUserGroupAssignment(scanner userGroupAssignmentScanner) (UserGroupAssignment, error) {
	var assignment UserGroupAssignment
	if err := scanner.Scan(
		&assignment.PrincipalSource,
		&assignment.PrincipalID,
		&assignment.GroupID,
		&assignment.CreatedAt,
		&assignment.UpdatedAt,
	); err != nil {
		return UserGroupAssignment{}, err
	}
	return assignment, nil
}

func normalizeAccessGroup(group AccessGroup) AccessGroup {
	if group.Kind == "" {
		group.Kind = accessGroupKindCustom
	}
	group.OwnerSource = strings.TrimSpace(group.OwnerSource)
	group.OwnerID = strings.TrimSpace(group.OwnerID)
	if group.OwnerSource == "" {
		group.OwnerSource = "system"
	}
	if group.OwnerID == "" {
		group.OwnerID = "legacy"
	}
	group.RoleBindings = normalizeAccessRoleBindings(group.RoleBindings)
	if len(group.RoleBindings) == 0 {
		group.RoleBindings = []AccessRoleBinding{{RoleID: "no-roles"}}
	}
	return group
}

func validateAccessGroup(group AccessGroup) error {
	if group.ID == "" {
		return fmt.Errorf("access group id is required")
	}
	if isBuiltinAccessGroupID(group.ID) {
		return fmt.Errorf("builtin access group cannot be stored as custom group")
	}
	if group.Name == "" {
		return fmt.Errorf("access group name is required")
	}
	if group.Kind != accessGroupKindCustom {
		return fmt.Errorf("access group kind must be custom")
	}
	if group.ReadOnly {
		return fmt.Errorf("custom access group cannot be readonly")
	}
	seenRoles := make(map[string]struct{}, len(group.RoleBindings))
	for _, binding := range group.RoleBindings {
		if strings.TrimSpace(binding.RoleID) == "" {
			return fmt.Errorf("access group role id is required")
		}
		if _, exists := seenRoles[binding.RoleID]; exists {
			return fmt.Errorf("access group role %q has more than one binding; combine its scope patterns", binding.RoleID)
		}
		seenRoles[binding.RoleID] = struct{}{}
		for _, pattern := range append(append([]string{}, binding.ClusterPatterns...), binding.ResourcePatterns...) {
			if _, err := regexp.Compile(pattern); err != nil {
				return fmt.Errorf("invalid access group scope pattern %q: %w", pattern, err)
			}
		}
	}
	return nil
}

func marshalAccessRoleBindings(bindings []AccessRoleBinding) (string, error) {
	if bindings == nil {
		bindings = []AccessRoleBinding{}
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].RoleID < bindings[j].RoleID })
	body, err := json.Marshal(bindings)
	if err != nil {
		return "", fmt.Errorf("encode access role bindings: %w", err)
	}
	return string(body), nil
}

func unmarshalAccessRoleBindings(value string) ([]AccessRoleBinding, error) {
	if value == "" {
		return nil, nil
	}
	var bindings []AccessRoleBinding
	if err := json.Unmarshal([]byte(value), &bindings); err != nil {
		return nil, err
	}
	return bindings, nil
}

func validateUserGroupAssignment(assignment UserGroupAssignment) error {
	if assignment.PrincipalSource == "" {
		return fmt.Errorf("principal source is required")
	}
	if assignment.PrincipalID == "" {
		return fmt.Errorf("principal id is required")
	}
	if assignment.GroupID == "" {
		return fmt.Errorf("group id is required")
	}
	return nil
}

func isBuiltinAccessGroupID(id string) bool {
	switch id {
	case "root", "admin", "user", "guest":
		return true
	default:
		return false
	}
}
