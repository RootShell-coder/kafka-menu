DELETE FROM session_cluster_selections;

ALTER TABLE session_cluster_selections
    ADD COLUMN principal_source TEXT NOT NULL DEFAULT '',
    ADD COLUMN principal_id TEXT NOT NULL DEFAULT '';

ALTER TABLE session_cluster_selections
    ALTER COLUMN principal_source DROP DEFAULT,
    ALTER COLUMN principal_id DROP DEFAULT;

CREATE INDEX idx_session_cluster_selections_principal
    ON session_cluster_selections(principal_source, principal_id);
