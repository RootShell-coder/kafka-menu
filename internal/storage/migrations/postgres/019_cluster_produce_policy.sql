ALTER TABLE clusters
ADD COLUMN produce_required_acks TEXT NOT NULL DEFAULT '',
ADD COLUMN produce_idempotence TEXT NOT NULL DEFAULT '',
ADD COLUMN produce_retry_max INTEGER NOT NULL DEFAULT 0,
ADD COLUMN produce_retry_backoff_ms BIGINT NOT NULL DEFAULT 0,
ADD COLUMN produce_compression TEXT NOT NULL DEFAULT '',
ADD COLUMN produce_partitioner TEXT NOT NULL DEFAULT '',
ADD COLUMN produce_max_record_bytes INTEGER NOT NULL DEFAULT 0,
ADD COLUMN produce_max_request_bytes INTEGER NOT NULL DEFAULT 0;
