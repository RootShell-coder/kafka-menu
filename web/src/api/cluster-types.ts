import type { PlatformEndpointExport } from "./platform-endpoint-types";

export interface ClusterSummary {
  id: string;
  name: string;
  bootstrap: string;
  readonly: boolean;
  enabled: boolean;
}

export interface ClusterRow {
  id: string;
  name: string;
  bootstrap_servers: string[];
  tls_enabled: boolean;
  tls_server_name?: string;
  tls_min_version?: string;
  sasl_mechanism?: string;
  kafka_version: string;
  kafka_compatible?: boolean;
  kafka_compatibility_error?: string;
  kafka_mixed_version: boolean;
  kafka_observed_brokers: number;
  kafka_capability_probed_at?: string;
  kafka_capability_stale: boolean;
  kafka_capability_source?: string;
  client_id?: string;
  rack_id?: string;
  metadata_refresh_ms?: number;
  metadata_retry_max?: number;
  metadata_backoff_ms?: number;
  dial_timeout_ms?: number;
  read_timeout_ms?: number;
  write_timeout_ms?: number;
  produce_required_acks?: string;
  produce_idempotence?: string;
  produce_retry_max?: number;
  produce_retry_backoff_ms?: number;
  produce_compression?: string;
  produce_partitioner?: string;
  produce_max_record_bytes?: number;
  produce_max_request_bytes?: number;
  platform_endpoints?: PlatformEndpointExport[];
  description?: string;
  readonly: boolean;
  enabled: boolean;
  active: boolean;
  created_at?: string;
  updated_at?: string;
}
