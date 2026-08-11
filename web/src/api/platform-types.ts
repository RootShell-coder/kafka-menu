export interface SchemaSubjectRow {
  name: string; version_count: number; latest_version?: number; latest_id?: number;
  schema_type?: string; compatibility?: string; reference_count: number; error_message?: string;
}
export interface SchemaReferenceRow { name: string; subject: string; version: number; }
export interface SchemaVersionRow { subject: string; version: number; }
export interface SchemaRow {
  subject: string; version: number; id: number; schema_type: string; schema: string;
  references: SchemaReferenceRow[];
  metadata?: SchemaMetadata; rule_set?: SchemaRuleSet;
}
export interface SchemaMetadata { tags?: Record<string, string[]>; properties?: Record<string, string>; sensitive?: string[]; }
export interface SchemaRuleSet { migrationRules?: SchemaRule[]; domainRules?: SchemaRule[]; }
export interface SchemaRule {
  name: string; doc?: string; kind: "CONDITION" | "TRANSFORM"; mode: "UPGRADE" | "DOWNGRADE" | "UPDOWN" | "WRITE" | "READ" | "WRITEREAD";
  type: string; tags?: string[]; params?: Record<string, string>; expr?: string; onSuccess?: string; onFailure?: string; disabled?: boolean;
}
export interface KSQLInfoRow { version: string; kafka_cluster_id: string; service_id: string; server_status: string; }
export interface KSQLObjectRow { kind: string; name: string; topic?: string; key_format?: string; value_format?: string; status?: string; partitions?: string; replicas?: string; }
export interface KSQLPropertyRow { name: string; value: string; }
export interface KSQLDetailRow { title: string; rows: KSQLPropertyRow[]; text?: string; }
export interface KSQLQueryResult { columns: string[]; rows: unknown[][]; raw?: unknown; }
