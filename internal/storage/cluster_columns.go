package storage

const clusterSelectColumns = `id, name, bootstrap_servers, tls_enabled, tls_server_name, tls_min_version, sasl_mechanism, kafka_version,
       client_id, rack_id, metadata_refresh_ms, metadata_retry_max, metadata_backoff_ms,
       dial_timeout_ms, read_timeout_ms, write_timeout_ms,
       produce_required_acks, produce_idempotence, produce_retry_max, produce_retry_backoff_ms,
       produce_compression, produce_partitioner, produce_max_record_bytes, produce_max_request_bytes,
	secret_ref, description, readonly, enabled, created_at, updated_at`

const clusterSelectColumnsC = `c.id, c.name, c.bootstrap_servers, c.tls_enabled, c.tls_server_name, c.tls_min_version, c.sasl_mechanism, c.kafka_version,
       c.client_id, c.rack_id, c.metadata_refresh_ms, c.metadata_retry_max, c.metadata_backoff_ms,
       c.dial_timeout_ms, c.read_timeout_ms, c.write_timeout_ms,
       c.produce_required_acks, c.produce_idempotence, c.produce_retry_max, c.produce_retry_backoff_ms,
       c.produce_compression, c.produce_partitioner, c.produce_max_record_bytes, c.produce_max_request_bytes,
	c.secret_ref, c.description, c.readonly, c.enabled, c.created_at, c.updated_at`
