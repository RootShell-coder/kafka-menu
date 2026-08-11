ALTER TABLE app_groups
    ADD COLUMN IF NOT EXISTS owner_source TEXT NOT NULL DEFAULT 'system',
    ADD COLUMN IF NOT EXISTS owner_id TEXT NOT NULL DEFAULT 'migration';

-- An empty Role Set must be an explicit default-deny assignment.  Keep the
-- fallback as a normal binding so API clients and operators can explain it.
UPDATE app_groups
SET role_bindings_json = '[{"role_id":"no-roles"}]'::jsonb,
    updated_at = now()
WHERE jsonb_array_length(role_bindings_json) = 0;

