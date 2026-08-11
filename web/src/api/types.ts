export interface BootstrapResponse {
  service: string;
  version: string;
  server_time: string;
  error_message?: string;
  active_cluster: ClusterSummary;
  capabilities: CapabilityState;
  navigation: NavigationItem[];
  metrics: Metric[];
  topics: TopicRow[];
  brokers?: BrokerRow[];
  consumer_groups?: ConsumerGroupRow[];
  controller_id?: number;
  audit_events: AuditEventRow[];
  api_strategy: APIStrategy;
}

export interface ClusterListResponse {
  server_time: string;
  clusters: ClusterRow[];
  total: number;
  supported_kafka_versions: string[];
}

export interface ClusterResponse {
  server_time: string;
  cluster: ClusterRow;
}

export interface ClusterMemberRow {
  principal_source: string;
  principal_id: string;
  username?: string;
  email?: string;
  assigned_at: string;
}

export interface ClusterMemberListResponse {
  server_time: string;
  members: ClusterMemberRow[];
  total: number;
}

export interface CertificateMaterialRow {
  id: string;
  kind: string;
  reference_count: number;
  created_at?: string;
  updated_at?: string;
}

export interface CertificateMaterialListResponse {
  server_time: string;
  materials: CertificateMaterialRow[];
  total: number;
}

export interface CertificateMaterialResponse {
  server_time: string;
  material: CertificateMaterialRow;
}

export interface KerberosMaterialRow {
  id: string;
  kind: "config" | "keytab" | "ccache";
  reference_count: number;
  created_at?: string;
  updated_at?: string;
}

export interface KerberosMaterialListResponse {
  server_time: string;
  materials: KerberosMaterialRow[];
  total: number;
}

export interface KerberosMaterialResponse {
  server_time: string;
  material: KerberosMaterialRow;
}

export interface ClusterTLSMaterialsRequest {
  ca_ref: string;
  client_cert_ref: string;
  client_key_ref: string;
}

export interface ClusterTLSMaterialsResponse extends ClusterTLSMaterialsRequest {
  server_time: string;
}

export interface ClusterKerberosSettingsResponse {
  server_time: string;
  kerberos_service: string;
  kerberos_realm: string;
  kerberos_config_ref: string;
  kerberos_auth_type: "user-password" | "keytab" | "ccache" | "";
  kerberos_keytab_ref: string;
  kerberos_ccache_ref: string;
}

export interface ClusterRequest {
  id: string;
  name: string;
  bootstrap_servers: string[];
  tls_enabled: boolean;
  tls_server_name?: string;
  tls_min_version?: string;
  sasl_mechanism?: string;
  kafka_version: string;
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
  platform_endpoints?: import("./platform-endpoint-types").PlatformEndpointExport[];
  description?: string;
  readonly: boolean;
  enabled: boolean;
  tls_materials?: ClusterTLSMaterialsRequest;
  sasl_credentials?: SASLCredentialsRequest;
}

export interface SASLCredentialsRequest {
  username: string;
  password: string;
  auth_identity: string;
  scram_authz_id: string;
  oauth_token_url: string;
  oauth_client_id: string;
  oauth_client_secret: string;
  oauth_scopes: string[];
  oauth_extensions: Record<string, string>;
  kerberos_service: string;
  kerberos_realm: string;
  kerberos_config_ref: string;
  kerberos_auth_type: "user-password" | "keytab" | "ccache";
  kerberos_keytab_ref: string;
  kerberos_ccache_ref: string;
}

export interface ClusterImportResponse {
  server_time: string;
  imported: number;
}

export interface ClusterTestResponse {
  server_time: string;
  error_message?: string;
  success: boolean;
  overview: Metric[];
}

export interface SettingsResponse {
  server_time: string;
  sections: SettingsGroup[];
  total: number;
}

export interface SettingsGroup {
  name: string;
  rows: SettingRow[];
}

export interface SettingRow {
  key: string;
  value: string;
  detail: string;
}

export interface CapabilityCatalogResponse {
  server_time: string;
  capabilities: CapabilityRow[];
  total: number;
}

export interface GroupsResponse {
  server_time: string;
  groups: AccessGroupRow[];
  total: number;
}

export interface PermissionRow { resource: string; action: string }
export interface AccessRoleRow { id: string; name: string; description: string; kind: string; readonly: boolean; version: number; archived_at?: string; permissions: PermissionRow[] }
export interface RolesResponse { server_time: string; roles: AccessRoleRow[]; total: number }
export interface RoleResponse { server_time: string; role: AccessRoleRow }
export interface AccessRoleRequest { id: string; version?: number; name: string; description: string; permissions: PermissionRow[] }
export interface RoleUsageResponse { server_time: string; role: AccessRoleRow; role_set_ids: string[]; total: number }
export interface AccessRoleCloneRequest { id: string; name: string; description: string }
export interface RoleBindingRow { role_id: string; cluster_patterns?: string[]; resource_patterns?: string[] }

export interface GroupResponse {
  server_time: string;
  group: AccessGroupRow;
}

export interface AccessGroupRequest {
  id: string;
  version?: number;
  name: string;
  description: string;
  role_bindings: RoleBindingRow[];
}

export interface EffectiveAccessResponse {
  server_time: string;
  principal: PrincipalRow;
  group: AccessGroupRow;
  capabilities: EffectiveCapabilityRow[];
  cluster: EffectiveAccessClusterPolicy;
  total: number;
}

export interface RootSessionResponse {
  server_time: string;
  available: boolean;
  authenticated: boolean;
  rotation_available: boolean;
  principal?: PrincipalRow;
  group?: AccessGroupRow;
  expires_at?: string;
}

export interface OIDCSessionResponse {
  server_time: string;
  available: boolean;
  authenticated: boolean;
  assigned: boolean;
  principal?: PrincipalRow;
  username?: string;
  group?: AccessGroupRow;
  expires_at?: string;
  login_url?: string;
  logout_url?: string;
}

export interface OverviewResponse {
  server_time: string;
  error_message?: string;
  active_cluster: ClusterSummary;
  capabilities: CapabilityState;
  metrics: Metric[];
}

export interface TopicsResponse {
  server_time: string;
  error_message?: string;
  topics: TopicRow[];
  total: number;
  next_page_token?: string;
}

export interface TopicDetailResponse {
  server_time: string;
  error_message?: string;
  topic: TopicDetailRow;
}

export interface BrokersResponse {
  server_time: string;
  error_message?: string;
  metrics_error?: string;
  controller_id: number;
  brokers: BrokerRow[];
  total: number;
}

export interface BrokerRefreshResponse {
  server_time: string;
  accepted: boolean;
}

export interface BrokerFeaturesResponse {
  server_time: string;
  error_message?: string;
  broker_count: number;
  features: ClusterFeatureRow[];
  api_versions: KafkaAPIVersionRow[];
}
export interface ClusterFeatureLevelsResponse { server_time: string; epoch: number; features: ClusterFeatureLevelRow[]; total: number; error_message?: string; }
export interface ClusterFeatureLevelRow { name: string; supported_min: number; supported_max: number; finalized_min: number; finalized_max: number; finalized: boolean; broker_count: number; }
export interface ClusterFeatureUpdateInput { name: string; target_level: number; allow_downgrade: boolean; }
export interface ClusterFeaturePlannedUpdate { name: string; supported_min: number; supported_max: number; current_finalized: number; target_level: number; allow_downgrade: boolean; }
export interface ClusterFeatureUpdatePreviewResponse { epoch: number; updates: ClusterFeaturePlannedUpdate[]; preview_token: string; expires_at: string; confirmation: string; }

export interface ClusterFeatureRow {
  name: string;
  supported: boolean;
  api_key: number;
  api_name: string;
  minimum_api_version: number;
  supported_brokers: number;
  total_brokers: number;
  reason?: string;
  minimum_kafka_version?: string;
  configured_kafka_version?: string;
}

export interface KafkaAPIVersionRow {
  broker_id: number;
  api_key: number;
  api_name: string;
  min_version: number;
  max_version: number;
}

export interface BrokerStorageResponse {
  server_time: string;
  error_message?: string;
  replicas: BrokerStorageReplicaRow[];
  total: number;
  next_page_token?: string;
}

export interface BrokerStorageReplicaRow {
  broker_id: number;
  path: string;
  topic: string;
  partition: number;
  size_bytes: number;
  offset_lag: number;
  temporary: boolean;
  total_bytes: number;
  usable_bytes: number;
}

export interface BrokerConfigsResponse { server_time: string; error_message?: string; configs: BrokerConfigRow[]; total: number; next_page_token?: string; }
export interface BrokerConfigRow { broker_id: number; name: string; value?: string; source: string; readonly: boolean; default: boolean; sensitive: boolean; type: number; documentation?: string; synonyms: BrokerConfigSynonymRow[]; }
export interface BrokerConfigSynonymRow { name: string; value?: string; source: string; }
export interface OperationResponse { operation_id?: string; duplicate?: boolean; operation: string; status: string; targets: OperationTargetResponse[]; }
export interface OperationTargetResponse { type: string; name?: string; topic?: string; partition?: number; status: string; error?: { code: string; message: string; retriable: boolean; outcome_unknown: boolean }; }

export interface ConsumerGroupsResponse {
  server_time: string;
  error_message?: string;
  lag_error?: string;
  groups: ConsumerGroupRow[];
  total: number;
  next_page_token?: string;
}

export interface GroupOffsetsResponse {
  server_time: string;
  error_message?: string;
  offsets: GroupOffsetRow[];
  total: number;
  next_page_token?: string;
}

export interface DeleteRecordsPartitionRequest {
  partition: number;
  before_offset: number;
}

export interface DeleteRecordsResponse {
  result: OperationResponse;
  topic: string;
  partitions: DeleteRecordsPartitionResult[];
  preview_token?: string;
  expires_at?: string;
}

export interface DeleteRecordsPartitionResult {
  partition: number;
  current_oldest: number;
  log_end: number;
  before_offset: number;
}

export interface CreateTopicRequest {
  name: string;
  partitions: number;
  replication_factor: number;
  configs: Record<string, string>;
  validate_only: boolean;
}

export interface CreatePartitionsRequest {
  total_partitions: number;
  validate_only: boolean;
}

export interface AlterTopicConfigsRequest {
  set: Record<string, string>;
  delete: string[];
  validate_only: boolean;
}

export interface ACLsResponse {
  server_time: string;
  error_message?: string;
  acls: ACLRow[];
  total: number;
  next_page_token?: string;
}

export interface QuotasResponse {
  server_time: string;
  error_message?: string;
  quotas: QuotaRow[];
  total: number;
  next_page_token?: string;
}

export interface SCRAMResponse {
  server_time: string;
  error_message?: string;
  credentials: SCRAMRow[];
  total: number;
  next_page_token?: string;
}

export interface ReassignmentsResponse {
  server_time: string;
  error_message?: string;
  reassignments: ReassignmentRow[];
  total: number;
  next_page_token?: string;
}

export interface ReassignmentChangeRequest { partition: number; target_replicas: number[]; }
export interface ReassignmentPlanChange {
  partition: number; current_replicas: number[] | null; target_replicas: number[] | null;
  adding_replicas: number[] | null; removing_replicas: number[] | null;
}
export interface ReassignmentPlanResponse {
  topic: string; changes: ReassignmentPlanChange[]; preview_token: string; expires_at: string;
}
export interface DurableOperationRow {
  id: string; idempotency_key?: string; principal_source: string; principal_id: string;
  request_id?: string; cluster_id: string; cluster_name: string; operation: string;
  status: string; target_json: string; result_json: string; error_message?: string;
  created_at: string; updated_at: string; started_at?: string; completed_at?: string;
}
export interface DurableOperationResponse { operation: DurableOperationRow; created: boolean; }
export interface OperationsResponse { server_time: string; operations: DurableOperationRow[]; total: number; next_page_token?: string; }
export interface OperationProgressResponse { server_time: string; operations: DurableOperationRow[]; total: number; note?: string; }

export interface MetadataSnapshotResponse {
  server_time: string;
  error_message?: string;
  active_cluster: ClusterSummary;
  capabilities: CapabilityState;
  metrics: Metric[];
  topics: TopicRow[];
  total_topics: number;
}

export interface AuditTailResponse {
  server_time: string;
  error_message?: string;
  events: AuditEventRow[];
  total: number;
}

export * from "./access-types";
import type { AccessGroupRow, CapabilityRow, EffectiveAccessClusterPolicy, EffectiveCapabilityRow, PrincipalRow } from "./access-types";
export * from "./cluster-types";
import type { ClusterRow, ClusterSummary } from "./cluster-types";
export * from "./platform-types";
export * from "./ksqldb-types";
export * from "./platform-endpoint-types";
export * from "./kafka-connect-types";
export * from "./schema-types";
export * from "./audit-types";
import type { AuditEventRow } from "./audit-types";
export * from "./topic-types";
import type { TopicDetailRow, TopicRow } from "./topic-types";
export * from "./broker-types";
import type { BrokerRow } from "./broker-types";
export * from "./message-types";
export * from "./consumer-group-types";
import type { ConsumerGroupRow, GroupOffsetRow } from "./consumer-group-types";
export * from "./governance-types";
import type { ACLRow, QuotaRow, ReassignmentRow, SCRAMRow } from "./governance-types";
export * from "./shell-types";
import type { APIStrategy, CapabilityState, Metric, NavigationItem } from "./shell-types";
