CREATE TABLE IF NOT EXISTS identity_principals (
    principal_source TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    username TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (principal_source, principal_id)
);

CREATE INDEX IF NOT EXISTS idx_identity_principals_last_seen
    ON identity_principals(last_seen_at);
