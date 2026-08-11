CREATE TABLE IF NOT EXISTS app_roles (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL CHECK (kind IN ('builtin', 'custom')),
    permissions_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    readonly BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE app_groups
    ADD COLUMN IF NOT EXISTS role_bindings_json JSONB NOT NULL DEFAULT '[]'::jsonb;

-- AKHQ-like authorization allows a principal to receive the union of several
-- local groups. Preserve existing rows while changing assignment identity.
ALTER TABLE app_user_group_assignments
    DROP CONSTRAINT IF EXISTS app_user_group_assignments_pkey;

ALTER TABLE app_user_group_assignments
    ADD CONSTRAINT app_user_group_assignments_pkey
    PRIMARY KEY (principal_source, principal_id, group_id);

CREATE INDEX IF NOT EXISTS app_user_group_assignments_principal_idx
    ON app_user_group_assignments (principal_source, principal_id);
