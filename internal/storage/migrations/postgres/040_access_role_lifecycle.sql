ALTER TABLE app_roles
    ADD COLUMN IF NOT EXISTS definition_version INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS archived_at TIMESTAMPTZ;

ALTER TABLE app_roles
    ADD CONSTRAINT app_roles_definition_version_positive
    CHECK (definition_version > 0) NOT VALID;

ALTER TABLE app_roles
    VALIDATE CONSTRAINT app_roles_definition_version_positive;

CREATE INDEX IF NOT EXISTS app_roles_active_custom_idx
    ON app_roles (lower(name), id)
    WHERE kind = 'custom' AND archived_at IS NULL;
