import type { KafkaAPIVersionRow } from "./types";

export interface BrokerRow {
  id: number;
  addr: string;
  host: string;
  port: string;
  rack?: string;
  controller: boolean;
  connected: boolean;
  status_stale: boolean;
  latency_available: boolean;
  latency_ms: number;
  checked_at?: string;
  connection_error?: string;
  response_queue: number;
  metrics_available: boolean;
  metrics_checked_at?: string;
  log_directory_count: number;
  replica_count: number;
  lagging_replica_count: number;
  future_replica_count: number;
  total_offset_lag: number;
  max_offset_lag: number;
  replica_size_bytes: number;
  total_bytes: number;
  usable_bytes: number;
  leadership_available: boolean;
  leader_count: number;
  preferred_leader_count: number;
  leadership_checked_at?: string;
  api_profile?: KafkaAPIVersionRow[];
  api_profile_error?: string;
}
