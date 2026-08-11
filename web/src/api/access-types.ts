import type { RoleBindingRow } from "./types";

export interface CapabilityRow {
  name: string;
  description: string;
  requires_writable_cluster: boolean;
  dangerous: boolean;
  resource: string;
  action: string;
  category: string;
  resource_label: string;
  action_label: string;
}

export interface AccessGroupRow {
  id: string;
  name: string;
  description: string;
  kind: string;
  owner_source: string;
  owner_id: string;
  readonly: boolean;
  local_only: boolean;
  version: number;
  capabilities: CapabilityGrantRow[];
  role_bindings?: RoleBindingRow[];
}

export interface CapabilityGrantRow {
  capability: string;
  cluster_ids?: string[];
  topic_patterns?: string[];
  consumer_group_patterns?: string[];
  schema_subject_patterns?: string[];
  ksqldb_object_patterns?: string[];
}

export interface GroupAssignmentRow {
  principal_source: string;
  principal_id: string;
  group_id: string;
  created_at?: string;
  updated_at?: string;
}

export interface IdentityPrincipalRow {
  source: string;
  id: string;
  username?: string;
  email?: string;
  created_at?: string;
  group_ids: string[];
  last_seen_at?: string;
  suspended_at?: string;
  active_sessions: number;
}

export interface IdentityPrincipalListResponse {
  server_time: string;
  principals: IdentityPrincipalRow[];
  total: number;
  next_page_token?: string;
}

export interface PrincipalRow {
  id: string;
  source: string;
}

export interface EffectiveCapabilityRow {
  name: string;
  granted: boolean;
  allowed: boolean;
  code?: string;
  reason?: string;
}

export interface EffectiveAccessClusterPolicy {
  id: string;
  name: string;
  readonly: boolean;
  credentials_mode: string;
}
