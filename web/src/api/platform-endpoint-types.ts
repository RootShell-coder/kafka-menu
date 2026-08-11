export type PlatformEndpointKind = "schema_registry" | "ksqldb" | "kafka_connect";

export interface PlatformEndpointRow {
  id: string;
  kind: PlatformEndpointKind;
  name: string;
  enabled: boolean;
  default: boolean;
  selected: boolean;
  request_timeout_ms: number;
  row_limit: number;
  byte_limit: number;
  health_status: "unknown" | "online" | "offline";
  health_checked_at?: string;
  last_error?: string;
  credentials_configured: boolean;
  task_log_links_configured: boolean;
}

export interface PlatformEndpointsResponse {
  server_time: string;
  endpoints: PlatformEndpointRow[];
}

export interface PlatformCredentialMutation {
  auth_type: "basic" | "bearer";
  username?: string;
  password?: string;
  bearer_token?: string;
}

export interface PlatformEndpointMutation {
  kind: PlatformEndpointKind;
  name: string;
  url?: string;
  enabled: boolean;
  default: boolean;
  request_timeout_ms: number;
  row_limit: number;
  byte_limit: number;
  credential?: PlatformCredentialMutation;
  clear_credential?: boolean;
  task_log_url_template?: string;
}

export interface PlatformEndpointExport {
  id: string;
  kind: PlatformEndpointKind;
  name: string;
  url: string;
  enabled: boolean;
  default: boolean;
  request_timeout_ms: number;
  row_limit: number;
  byte_limit: number;
  task_log_url_template?: string;
}
