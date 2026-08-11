CREATE TABLE IF NOT EXISTS cluster_user_assignments (
    principal_source TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    cluster_id TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (principal_source, principal_id, cluster_id)
);

CREATE INDEX IF NOT EXISTS idx_cluster_user_assignments_cluster ON cluster_user_assignments(cluster_id);
