import type { SchemaIDResponse, SchemaRow, SchemaVersionRow } from "../api/types";

export type SchemaViewMode = "raw" | "canonical" | "side-by-side" | "diff";

const storedMode = localStorage.getItem("kafkamenu.schema.view-mode");

export const schemaWorkspace = {
  viewMode: (storedMode === "raw" || storedMode === "canonical" || storedMode === "side-by-side" || storedMode === "diff" ? storedMode : "canonical") as SchemaViewMode,
  compareVersion: null as number | null,
  compareSchema: null as SchemaRow | null,
  referencedBy: [] as SchemaVersionRow[],
  referencedByState: "idle" as "idle" | "loading" | "ready" | "error",
  referencedByError: "",
  lookupID: "",
  lookupResult: null as SchemaIDResponse | null,
  lookupState: "idle" as "idle" | "loading" | "ready" | "error",
  lookupError: "",
  abort: null as AbortController | null,
  cache: new Map<string, SchemaRow>(),
};

export function schemaCacheKey(subject: string, version: number): string { return `${subject}\u0000${version}`; }

export function cacheSchema(schema: SchemaRow): void {
  if (schema.subject && schema.version > 0) schemaWorkspace.cache.set(schemaCacheKey(schema.subject, schema.version), schema);
}

export function resetSchemaWorkspaceSubject(): void {
  schemaWorkspace.abort?.abort();
  schemaWorkspace.abort = null;
  schemaWorkspace.compareVersion = null;
  schemaWorkspace.compareSchema = null;
  schemaWorkspace.referencedBy = [];
  schemaWorkspace.referencedByState = "idle";
  schemaWorkspace.referencedByError = "";
}

export function resetSchemaWorkspace(): void {
  resetSchemaWorkspaceSubject();
  schemaWorkspace.lookupID = "";
  schemaWorkspace.lookupResult = null;
  schemaWorkspace.lookupState = "idle";
  schemaWorkspace.lookupError = "";
  schemaWorkspace.cache.clear();
}
