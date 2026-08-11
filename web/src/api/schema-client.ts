import type {
  CompatibilityResponse, SchemaCapabilitiesResponse, SchemaCompatibilityMutationInput, SchemaDeleteMutationInput, SchemaIDResponse, SchemaMutationResponse, SchemaPreviewResponse, SchemaReferencedByResponse, SchemaResponse, SchemaSubjectSummariesResponse, SchemaVersionMutationInput,
  SchemaSubjectsResponse, SchemaVersionsResponse,
} from "./types";
import { loadJSON } from "./request";

interface SchemaListParams {
  pageSize: number; pageToken: string; filter: string; sort: string; order: "asc" | "desc";
  fields?: string[]; timeoutMs?: number;
}

export function loadSchemaSubjects(params: SchemaListParams, signal?: AbortSignal): Promise<SchemaSubjectsResponse> {
  return loadJSON<SchemaSubjectsResponse>(`/api/v1/schema-registry/subjects?${listQuery(params)}`, signal);
}

export function loadSchemaSubjectSummaries(subjects: string[], signal?: AbortSignal): Promise<SchemaSubjectSummariesResponse> {
  const query = new URLSearchParams();
  for (const subject of subjects.slice(0, 100)) query.append("subject", subject);
  return loadJSON<SchemaSubjectSummariesResponse>(`/api/v1/schema-registry/subject-summaries?${query}`, signal);
}

export function loadSchemaVersions(subject: string, signal?: AbortSignal): Promise<SchemaVersionsResponse> {
  return loadJSON<SchemaVersionsResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions`, signal);
}

export function loadSchema(subject: string, version: number, signal?: AbortSignal): Promise<SchemaResponse> {
  return loadJSON<SchemaResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions/${version}`, signal);
}

export function loadSchemaByID(id: number, signal?: AbortSignal): Promise<SchemaIDResponse> {
  return loadJSON<SchemaIDResponse>(`/api/v1/schema-registry/schemas/ids/${id}`, signal);
}

export function loadSchemaReferencedBy(subject: string, version: number, signal?: AbortSignal): Promise<SchemaReferencedByResponse> {
  return loadJSON<SchemaReferencedByResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions/${version}/referenced-by`, signal);
}

export function previewSchemaVersion(subject: string, input: SchemaVersionMutationInput, signal?: AbortSignal): Promise<SchemaPreviewResponse> {
  return loadJSON<SchemaPreviewResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions/preview`, signal, { method: "POST", body: JSON.stringify(input) });
}

export function registerSchemaVersion(subject: string, input: SchemaVersionMutationInput, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions`, signal, { method: "POST", body: JSON.stringify(input) });
}

export function loadSchemaGlobalConfig(signal?: AbortSignal): Promise<CompatibilityResponse> {
  return loadJSON<CompatibilityResponse>("/api/v1/schema-registry/config", signal);
}

export function loadSchemaSubjectConfig(subject: string, signal?: AbortSignal): Promise<CompatibilityResponse> {
  return loadJSON<CompatibilityResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/config`, signal);
}

export function loadSchemaCapabilities(signal?: AbortSignal): Promise<SchemaCapabilitiesResponse> {
  return loadJSON<SchemaCapabilitiesResponse>("/api/v1/schema-registry/capabilities", signal);
}

export function updateSchemaGlobalCompatibility(input: SchemaCompatibilityMutationInput, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>("/api/v1/schema-registry/config", signal, { method: "PUT", body: JSON.stringify(input) });
}

export function updateSchemaSubjectCompatibility(subject: string, input: SchemaCompatibilityMutationInput, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/config`, signal, { method: "PUT", body: JSON.stringify(input) });
}

export function inheritSchemaGlobalCompatibility(subject: string, confirmation: string, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/config`, signal, { method: "DELETE", body: JSON.stringify({ confirmation }) });
}

export function deleteSchemaVersion(subject: string, version: number, input: SchemaDeleteMutationInput, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}/versions/${version}`, signal, { method: "DELETE", body: JSON.stringify(input) });
}

export function deleteSchemaSubject(subject: string, input: SchemaDeleteMutationInput, signal?: AbortSignal): Promise<SchemaMutationResponse> {
  return loadJSON<SchemaMutationResponse>(`/api/v1/schema-registry/subjects/${encodeURIComponent(subject)}`, signal, { method: "DELETE", body: JSON.stringify(input) });
}

function listQuery(params: SchemaListParams): string {
  const query = new URLSearchParams({
    page_size: String(params.pageSize), filter: params.filter, sort: params.sort, order: params.order,
    timeout_ms: String(params.timeoutMs ?? 30000),
  });
  if (params.pageToken) query.set("page_token", params.pageToken);
  if (params.fields?.length) query.set("fields", params.fields.join(","));
  return query.toString();
}
