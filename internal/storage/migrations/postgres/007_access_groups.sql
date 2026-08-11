CREATE TABLE IF NOT EXISTS app_groups (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'custom',
    capability_grants_json TEXT NOT NULL DEFAULT '[]',
    readonly BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (kind = 'custom')
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_app_groups_name ON app_groups(LOWER(name));

CREATE TABLE IF NOT EXISTS app_user_group_assignments (
    principal_source TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    group_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (principal_source, principal_id)
);

CREATE INDEX IF NOT EXISTS idx_app_user_group_assignments_group_id
    ON app_user_group_assignments(group_id);
