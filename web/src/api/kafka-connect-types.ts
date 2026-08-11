export interface KafkaConnectTaskRow {
  id: number;
  state: string;
  worker: string;
  log_url?: string;
  failed: boolean;
}

export interface KafkaConnectorRow {
  name: string;
  type: string;
  state: string;
  worker: string;
  endpoint_id?: string;
  endpoint_name?: string;
  tasks: KafkaConnectTaskRow[];
  lifecycle: "healthy" | "degraded" | "failed" | "paused" | "stopped" | "transitioning" | "unavailable" | "unknown";
  failed_task_count: number;
}

export interface KafkaConnectorsResponse {
  server_time: string;
  connectors: KafkaConnectorRow[];
  endpoint_id?: string;
  endpoint_name?: string;
  total: number;
  next_page_token?: string;
  truncated?: boolean;
  error_message?: string;
}

export interface KafkaConnectorTopicsResponse {
  server_time: string;
  connector: string;
  topics: string[];
  total: number;
}

export interface KafkaConnectPluginRow { class: string; type: string; version: string; }

export interface KafkaConnectPluginsResponse {
  server_time: string;
  plugins: KafkaConnectPluginRow[];
  endpoint_id?: string;
  endpoint_name?: string;
  error_message?: string;
}

export type KafkaConnectCapabilityState = "supported" | "unsupported" | "unknown";

export interface KafkaConnectWorkerInfo {
  version: string;
  commit: string;
  kafka_cluster_id: string;
}

export interface KafkaConnectWorkerCapabilities {
  connector_plugins: KafkaConnectCapabilityState;
  config_validation: KafkaConnectCapabilityState;
  connector_topics: KafkaConnectCapabilityState;
  connector_offsets: KafkaConnectCapabilityState;
  stop_connector: KafkaConnectCapabilityState;
  source: string;
}

export interface KafkaConnectWorkerResponse {
  server_time: string;
  endpoint_id?: string;
  endpoint_name?: string;
  endpoint_state: string;
  info?: KafkaConnectWorkerInfo;
  capabilities: KafkaConnectWorkerCapabilities;
  error_message?: string;
}

export interface KafkaConnectConfigDefinition {
  name: string;
  type: string;
  required: boolean;
  importance: string;
  display_name?: string;
  documentation?: string;
  group?: string;
  order?: number;
  width?: string;
}

export interface KafkaConnectValidation {
  name: string;
  error_count: number;
  errors: Record<string, string[]>;
  definitions: KafkaConnectConfigDefinition[];
}

export interface KafkaConnectConfigDiff {
  added: string[];
  changed: string[];
  removed: string[];
  preserved_secret_keys: string[];
  unchanged_count: number;
}

export interface KafkaConnectConfigPreviewResponse {
  server_time: string;
  connector: string;
  diff: KafkaConnectConfigDiff;
  validation: KafkaConnectValidation;
  confirmation: string;
  preview_token: string;
  expires_at: string;
  can_apply: boolean;
}

export interface KafkaConnectManagedPlugin {
  owner: string;
  name: string;
  version: string;
  title: string;
  install_coordinate: string;
  installed: boolean;
  installed_version?: string;
}

export interface KafkaConnectManagedVersion {
  version: string;
}

export interface KafkaConnectCatalogResponse {
  server_time: string;
  plugins: KafkaConnectManagedPlugin[];
  total: number;
  next_page_token?: string;
  error_message?: string;
}

export interface KafkaConnectCatalogDetailResponse {
  server_time: string;
  plugin?: KafkaConnectManagedPlugin;
  versions: KafkaConnectManagedVersion[];
  worker_version?: string;
  compatibility: "installed";
  compatibility_explanation: string;
  error_message?: string;
}

export interface KafkaConnectPluginInstallPreviewResponse {
  server_time: string;
  plugin: KafkaConnectManagedPlugin;
  version: string;
  coordinate: string;
  endpoint_id?: string;
  installed_plugin_count: number;
  confirmation: string;
  preview_token: string;
  expires_at: string;
  restart_required: boolean;
  verification: string;
}

export interface KafkaConnectPluginInstallApplyResponse {
  success: boolean;
  created: boolean;
  operation_id: string;
  status: string;
}

export interface KafkaConnectPluginRemovePreviewResponse {
  server_time: string;
  owner: string;
  plugin: string;
  version: string;
  coordinate: string;
  confirmation: string;
  preview_token: string;
  expires_at: string;
  restart_required: boolean;
  verification: string;
}

export type KafkaConnectOffsetFieldType = "string" | "number" | "boolean" | "null" | "json";

export interface KafkaConnectOffsetField {
  name: string;
  type: KafkaConnectOffsetFieldType;
  value: string;
}

export interface KafkaConnectOffset {
  partition: KafkaConnectOffsetField[];
  offset: KafkaConnectOffsetField[];
}

export interface KafkaConnectOffsetsResponse {
  server_time: string;
  connector: string;
  endpoint_id?: string;
  endpoint_name?: string;
  offsets: KafkaConnectOffset[];
  total: number;
  truncated?: boolean;
}

export interface KafkaConnectOffsetPreviewResponse {
  server_time: string;
  connector: string;
  action: "alter" | "reset";
  current: KafkaConnectOffset[];
  current_total: number;
  requested: KafkaConnectOffset[];
  confirmation: string;
  preview_token: string;
  expires_at: string;
}
