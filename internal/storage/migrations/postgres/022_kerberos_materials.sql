CREATE TABLE IF NOT EXISTS kerberos_materials (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('config', 'keytab', 'ccache')),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS kerberos_config_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS kerberos_keytab_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE kafka_secrets ADD COLUMN IF NOT EXISTS kerberos_ccache_ref TEXT NOT NULL DEFAULT '';

ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS kerberos_config_path;
ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS kerberos_keytab_path;
ALTER TABLE kafka_secrets DROP COLUMN IF EXISTS kerberos_ccache_path;
