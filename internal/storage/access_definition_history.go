package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

type AccessRoleVersion struct {
	RoleID      string
	Version     int
	Name        string
	Description string
	Permissions []AccessPermission
	RecordedAt  string
}

type AccessGroupVersion struct {
	GroupID      string
	Version      int
	Name         string
	Description  string
	RoleBindings []AccessRoleBinding
	RecordedAt   string
}

func (s *Store) ListAccessRoleVersions(ctx context.Context, id string) ([]AccessRoleVersion, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT role_id,version,name,description,permissions_json,recorded_at
FROM app_role_versions WHERE role_id=$1 ORDER BY version DESC`, id)
	if err != nil {
		return nil, fmt.Errorf("list access role %s versions: %w", id, err)
	}
	defer rows.Close()
	versions := []AccessRoleVersion{}
	for rows.Next() {
		version, err := scanAccessRoleVersion(rows)
		if err != nil {
			return nil, err
		}
		versions = append(versions, version)
	}
	return versions, rows.Err()
}

func (s *Store) ListAccessGroupVersions(ctx context.Context, id string) ([]AccessGroupVersion, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT group_id,version,name,description,role_bindings_json,recorded_at
FROM app_group_versions WHERE group_id=$1 ORDER BY version DESC`, id)
	if err != nil {
		return nil, fmt.Errorf("list access Role Set %s versions: %w", id, err)
	}
	defer rows.Close()
	versions := []AccessGroupVersion{}
	for rows.Next() {
		version, err := scanAccessGroupVersion(rows)
		if err != nil {
			return nil, err
		}
		versions = append(versions, version)
	}
	return versions, rows.Err()
}

func restoreAccessRoleVersion(ctx context.Context, tx *sql.Tx, id string, version int) error {
	current, err := scanAccessRole(tx.QueryRowContext(ctx, `SELECT id,name,description,kind,permissions_json,readonly,
definition_version,archived_at,created_at,updated_at FROM app_roles WHERE id=$1`, id))
	if err == sql.ErrNoRows {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if current.Kind != "custom" || current.ReadOnly || current.ArchivedAt != "" {
		return ErrAccessRoleImmutable
	}
	snapshot, err := scanAccessRoleVersion(tx.QueryRowContext(ctx, `SELECT role_id,version,name,description,
permissions_json,recorded_at FROM app_role_versions WHERE role_id=$1 AND version=$2`, id, version))
	if err == sql.ErrNoRows {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	return upsertAccessRole(ctx, tx, AccessRole{
		ID:          id,
		Name:        snapshot.Name,
		Description: snapshot.Description,
		Kind:        "custom",
		Permissions: snapshot.Permissions,
	})
}

func restoreAccessGroupVersion(ctx context.Context, tx *sql.Tx, id string, version int) error {
	current, err := scanAccessGroup(tx.QueryRowContext(ctx, `SELECT id,name,description,kind,owner_source,owner_id,
role_bindings_json,readonly,definition_version,created_at,updated_at FROM app_groups WHERE id=$1`, id))
	if err == sql.ErrNoRows {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if current.Kind != accessGroupKindCustom || current.ReadOnly {
		return fmt.Errorf("builtin Role Set is immutable")
	}
	snapshot, err := scanAccessGroupVersion(tx.QueryRowContext(ctx, `SELECT group_id,version,name,description,
role_bindings_json,recorded_at FROM app_group_versions WHERE group_id=$1 AND version=$2`, id, version))
	if err == sql.ErrNoRows {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	return upsertAccessGroup(ctx, tx, AccessGroup{
		ID:           id,
		Name:         snapshot.Name,
		Description:  snapshot.Description,
		Kind:         accessGroupKindCustom,
		OwnerSource:  current.OwnerSource,
		OwnerID:      current.OwnerID,
		RoleBindings: snapshot.RoleBindings,
	})
}

type accessVersionScanner interface {
	Scan(...any) error
}

func scanAccessRoleVersion(scanner accessVersionScanner) (AccessRoleVersion, error) {
	var version AccessRoleVersion
	var body []byte
	var recordedAt time.Time
	if err := scanner.Scan(&version.RoleID, &version.Version, &version.Name, &version.Description, &body, &recordedAt); err != nil {
		return AccessRoleVersion{}, err
	}
	if err := json.Unmarshal(body, &version.Permissions); err != nil {
		return AccessRoleVersion{}, fmt.Errorf("decode access role %s version %d: %w", version.RoleID, version.Version, err)
	}
	version.RecordedAt = recordedAt.UTC().Format(time.RFC3339Nano)
	return version, nil
}

func scanAccessGroupVersion(scanner accessVersionScanner) (AccessGroupVersion, error) {
	var version AccessGroupVersion
	var body []byte
	var recordedAt time.Time
	if err := scanner.Scan(&version.GroupID, &version.Version, &version.Name, &version.Description, &body, &recordedAt); err != nil {
		return AccessGroupVersion{}, err
	}
	bindings, err := unmarshalAccessRoleBindings(string(body))
	if err != nil {
		return AccessGroupVersion{}, fmt.Errorf("decode access Role Set %s version %d: %w", version.GroupID, version.Version, err)
	}
	version.RoleBindings = bindings
	version.RecordedAt = recordedAt.UTC().Format(time.RFC3339Nano)
	return version, nil
}
