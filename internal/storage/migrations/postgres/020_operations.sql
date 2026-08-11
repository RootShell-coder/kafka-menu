CREATE TABLE operations (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL DEFAULT '',
    principal_source TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    request_id TEXT NOT NULL DEFAULT '',
    cluster_id TEXT NOT NULL,
    cluster_name TEXT NOT NULL DEFAULT '',
    operation TEXT NOT NULL,
    status TEXT NOT NULL,
    target_json TEXT NOT NULL DEFAULT '{}',
    result_json TEXT NOT NULL DEFAULT '{}',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    CONSTRAINT operations_status_check CHECK (status IN (
        'requested', 'running', 'submitted', 'succeeded', 'failed',
        'partial', 'outcome_unknown', 'reconciled', 'cancelled'
    ))
);

CREATE UNIQUE INDEX operations_idempotency_unique
ON operations(principal_source, principal_id, cluster_id, operation, idempotency_key)
WHERE idempotency_key <> '';

CREATE INDEX operations_cluster_updated_idx ON operations(cluster_id, updated_at DESC);
CREATE INDEX operations_principal_updated_idx ON operations(principal_source, principal_id, updated_at DESC);
CREATE INDEX operations_recovery_idx ON operations(status, updated_at)
WHERE status IN ('requested', 'running', 'submitted', 'outcome_unknown');
