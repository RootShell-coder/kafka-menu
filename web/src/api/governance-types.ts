import type { OperationResponse } from "./types";

export interface ACLRow {
  resource_type: string;
  resource_name: string;
  pattern_type: string;
  principal: string;
  host: string;
  operation: string;
  permission_type: string;
}

export interface ACLDeleteResponse {
  result: OperationResponse;
  matches: ACLRow[];
  deleted: number;
  preview_token?: string;
  expires_at?: string;
}

export interface QuotaRow {
  entity: string;
  components: ClientQuotaEntityComponent[];
  config_key: string;
  value: number;
}

export interface ClientQuotaEntityComponent {
  type: "user" | "client-id" | "ip";
  match: "exact" | "default";
  name?: string;
}

export interface AlterClientQuotaRequest {
  entity: ClientQuotaEntityComponent[];
  config_key: string;
  value: number;
  remove: boolean;
  validate_only: boolean;
}

export interface SCRAMRow {
  user: string;
  mechanism: string;
  iterations: number;
  error_message?: string;
}

export interface ReassignmentRow {
  topic: string;
  partition: number;
  replicas: number[] | null;
  adding_replicas: number[] | null;
  removing_replicas: number[] | null;
  progress_available: boolean;
  progress_percent: number;
  copied_bytes: number;
  estimated_bytes: number;
  progress_updated_at?: string;
}
