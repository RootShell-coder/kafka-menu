-- Emergency rollback for migration 030. Stop Kafka Menu first and deploy the
-- pre-030 binary only after this transaction commits. Assignments are not
-- rewritten because migration 030 never changes them.
BEGIN;

ALTER TABLE app_groups
    ADD COLUMN IF NOT EXISTS capability_grants_json TEXT NOT NULL DEFAULT '[]';

DELETE FROM app_roles role_row
USING app_groups group_row,
      LATERAL jsonb_array_elements(group_row.role_bindings_json) binding(value)
WHERE role_row.id = binding.value->>'role_id'
  AND role_row.id LIKE 'migrated-%'
  AND role_row.description LIKE 'Migrated from the legacy direct capability %';

UPDATE app_groups group_row
SET capability_grants_json = backup.capability_grants_json::text,
    role_bindings_json = backup.role_bindings_json,
    updated_at = now()
FROM access_migration_030_backup_groups backup
WHERE backup.group_id = group_row.id;

COMMIT;
