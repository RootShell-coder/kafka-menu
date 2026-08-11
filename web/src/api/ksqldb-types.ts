import type { KSQLDetailRow, KSQLInfoRow, KSQLObjectRow, KSQLQueryResult } from "./platform-types";

export interface KSQLInfoResponse {
  server_time: string;
  error_message?: string;
  info: KSQLInfoRow;
}

export interface KSQLObjectsResponse {
  server_time: string;
  error_message?: string;
  objects: KSQLObjectRow[];
  total: number;
  next_page_token?: string;
}

export interface KSQLDetailResponse {
  server_time: string;
  error_message?: string;
  detail: KSQLDetailRow;
}

export interface KSQLQueryResponse {
  server_time: string;
  error_message?: string;
  result: KSQLQueryResult;
}

export interface KSQLQueryRequest {
  sql: string;
  row_limit: number;
  byte_limit: number;
}

export interface KSQLQueryRunResponse {
  server_time: string;
  result: KSQLQueryResult;
  rows: number;
  bytes: number;
  elapsed_ms: number;
  truncated: boolean;
}

export interface KSQLStatementPreviewResponse {
  server_time: string;
  class: "ddl" | "dml";
  verb: string;
  objects: string[];
  dangerous: boolean;
  required_confirmation: string;
}

export interface KSQLStatementResponse {
  server_time: string;
  class: string;
  verb: string;
  objects: string[];
  message: string;
}

export interface KSQLPushEvent {
  sequence: number;
  row: boolean;
  payload: unknown;
}

export interface KSQLPushComplete {
  rows: number;
  bytes: number;
  elapsed_ms: number;
  truncated: boolean;
}

