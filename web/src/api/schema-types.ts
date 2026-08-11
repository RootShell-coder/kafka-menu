import type { SchemaMetadata, SchemaRow, SchemaRuleSet, SchemaSubjectRow, SchemaVersionRow } from "./platform-types";

export interface SchemaSubjectsResponse {
  server_time: string; error_message?: string; subjects: SchemaSubjectRow[]; total: number;
  next_page_token?: string; endpoint_status: string;
}
export interface SchemaSubjectSummariesResponse { server_time: string; error_message?: string; summaries: SchemaSubjectRow[]; endpoint_status: string; }
export interface SchemaVersionsResponse { server_time: string; error_message?: string; subject: string; versions: number[]; total: number; }
export interface SchemaResponse { server_time: string; error_message?: string; schema: SchemaRow; }
export interface SchemaIDResponse { server_time: string; error_message?: string; schema: SchemaRow; versions: SchemaVersionRow[]; }
export interface SchemaReferencedByResponse { server_time: string; error_message?: string; versions: SchemaVersionRow[]; }

export interface SchemaMutationReference { name: string; subject: string; version: number; }
export interface SchemaVersionMutationInput {
  schema_type: string; schema: string; references: SchemaMutationReference[];
  metadata?: SchemaMetadata; rule_set?: SchemaRuleSet; normalize?: boolean;
  preview_token?: string; confirmation?: string;
}
export interface SchemaValidationDiagnostic { severity: string; message: string; line?: number; column?: number; }
export interface SchemaPreviewResponse {
  valid: boolean; diagnostics: SchemaValidationDiagnostic[]; compatibility_checked: boolean;
  compatible: boolean; compatibility_messages: string[]; existing_subject: boolean; base_version: number;
  preview_token?: string; expires_at?: string;
}
export interface SchemaMutationResponse { success: boolean; id?: number; version?: number; versions?: number[]; level?: string; }
export interface SchemaCompatibilityMutationInput { level: string; confirmation: string; }
export interface SchemaDeleteMutationInput { permanent: boolean; confirmation: string; }
export interface CompatibilityResponse { server_time: string; error_message?: string; subject?: string; level: string; inherited?: boolean; }
export interface SchemaCapabilitiesResponse {
  server_time: string; error_message?: string; schema_types: string[]; metadata_advertised: boolean;
  rule_set_advertised: boolean; normalize_advertised: boolean; restore_supported: boolean; restore_explanation?: string;
}
