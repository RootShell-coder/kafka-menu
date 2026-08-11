CREATE TABLE IF NOT EXISTS platform_endpoints (
    id TEXT PRIMARY KEY,
    cluster_id TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('schema_registry', 'ksqldb', 'kafka_connect')),
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    credential_ref TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    request_timeout_ms BIGINT NOT NULL DEFAULT 10000 CHECK (request_timeout_ms BETWEEN 100 AND 120000),
    row_limit INTEGER NOT NULL DEFAULT 500 CHECK (row_limit BETWEEN 1 AND 500),
    byte_limit BIGINT NOT NULL DEFAULT 33554432 CHECK (byte_limit BETWEEN 1024 AND 33554432),
    health_status TEXT NOT NULL DEFAULT 'unknown' CHECK (health_status IN ('unknown', 'online', 'offline')),
    health_checked_at TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE(cluster_id, kind, name)
);

CREATE UNIQUE INDEX IF NOT EXISTS platform_endpoints_one_default
    ON platform_endpoints(cluster_id, kind) WHERE is_default;
CREATE INDEX IF NOT EXISTS platform_endpoints_cluster_kind
    ON platform_endpoints(cluster_id, kind, enabled, name);

INSERT INTO platform_endpoints(id, cluster_id, kind, name, url, enabled, is_default, created_at, updated_at)
SELECT id || ':schema-registry:default', id, 'schema_registry', 'Default', schema_registry_url, TRUE, TRUE, updated_at, updated_at
FROM clusters WHERE btrim(schema_registry_url) <> ''
ON CONFLICT(id) DO NOTHING;

INSERT INTO platform_endpoints(id, cluster_id, kind, name, url, enabled, is_default, created_at, updated_at)
SELECT id || ':ksqldb:default', id, 'ksqldb', 'Default', ksqldb_url, TRUE, TRUE, updated_at, updated_at
FROM clusters WHERE btrim(ksqldb_url) <> ''
ON CONFLICT(id) DO NOTHING;

INSERT INTO platform_endpoints(id, cluster_id, kind, name, url, enabled, is_default, created_at, updated_at)
SELECT id || ':kafka-connect:default', id, 'kafka_connect', 'Default', kafka_connect_url, TRUE, TRUE, updated_at, updated_at
FROM clusters WHERE btrim(kafka_connect_url) <> ''
ON CONFLICT(id) DO NOTHING;

CREATE TABLE IF NOT EXISTS session_platform_endpoint_selections (
    session_id TEXT NOT NULL,
    cluster_id TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('schema_registry', 'ksqldb', 'kafka_connect')),
    endpoint_id TEXT NOT NULL REFERENCES platform_endpoints(id) ON DELETE CASCADE,
    principal_source TEXT NOT NULL DEFAULT '',
    principal_id TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY(session_id, cluster_id, kind)
);

CREATE INDEX IF NOT EXISTS session_platform_endpoint_principal
    ON session_platform_endpoint_selections(principal_source, principal_id);
