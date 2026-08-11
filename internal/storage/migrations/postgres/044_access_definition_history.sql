ALTER TABLE app_groups
    ADD COLUMN IF NOT EXISTS definition_version INTEGER NOT NULL DEFAULT 1;

ALTER TABLE app_groups
    ADD CONSTRAINT app_groups_definition_version_positive
    CHECK (definition_version > 0) NOT VALID;

ALTER TABLE app_groups
    VALIDATE CONSTRAINT app_groups_definition_version_positive;

CREATE TABLE IF NOT EXISTS app_role_versions (
    role_id TEXT NOT NULL REFERENCES app_roles(id) ON DELETE CASCADE,
    version INTEGER NOT NULL CHECK (version > 0),
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    permissions_json JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (role_id, version)
);

CREATE TABLE IF NOT EXISTS app_group_versions (
    group_id TEXT NOT NULL REFERENCES app_groups(id) ON DELETE CASCADE,
    version INTEGER NOT NULL CHECK (version > 0),
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    role_bindings_json JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, version)
);

INSERT INTO app_role_versions (role_id, version, name, description, permissions_json, recorded_at)
SELECT id, definition_version, name, description, permissions_json, updated_at
FROM app_roles
ON CONFLICT (role_id, version) DO NOTHING;

INSERT INTO app_group_versions (group_id, version, name, description, role_bindings_json, recorded_at)
SELECT id, definition_version, name, description, role_bindings_json, updated_at
FROM app_groups
ON CONFLICT (group_id, version) DO NOTHING;
