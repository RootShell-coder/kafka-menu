CREATE TABLE IF NOT EXISTS cluster_broker_topology (
    cluster_id TEXT NOT NULL REFERENCES clusters(id) ON DELETE CASCADE,
    broker_id INTEGER NOT NULL,
    address TEXT NOT NULL,
    host TEXT NOT NULL,
    port TEXT NOT NULL,
    rack TEXT NOT NULL DEFAULT '',
    controller BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (cluster_id, broker_id)
);

CREATE INDEX IF NOT EXISTS cluster_broker_topology_cluster_idx
    ON cluster_broker_topology(cluster_id, broker_id);
