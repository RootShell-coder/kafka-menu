import { loadSchema, loadSchemaByID, loadSchemaReferencedBy } from "../api/client";
import { elements } from "./dom";
import { renderResourceTable } from "./render";
import { refreshSchemaRegistry } from "./schema-registry";
import { cacheSchema, resetSchemaWorkspaceSubject, schemaCacheKey, schemaWorkspace, type SchemaViewMode } from "./schema-workspace-state";
import { state } from "./state";
import { resetCurrentTablePage } from "./table-view";

export function setSchemaViewMode(mode: SchemaViewMode): void {
  schemaWorkspace.viewMode = mode;
  localStorage.setItem("kafkamenu.schema.view-mode", mode);
  renderResourceTable();
}

export async function selectSchemaVersion(version: number): Promise<void> {
  const subject = state.selectedSchemaSubject;
  if (!subject || !state.schemaVersions.includes(version)) return;
  state.selectedSchemaVersion = version;
  state.schemaDetailState = "loading";
  state.schemaDetailError = "";
  schemaWorkspace.referencedBy = [];
  schemaWorkspace.referencedByState = "loading";
  schemaWorkspace.referencedByError = "";
  renderResourceTable();
  try {
    const schema = await schemaFor(subject, version);
    if (state.selectedSchemaSubject !== subject || state.selectedSchemaVersion !== version) return;
    state.selectedSchema = schema;
    state.schemaDetailState = "ready";
    await loadReverseReferences(subject, version);
  } catch (error) {
    state.schemaDetailState = "error";
    state.schemaDetailError = errorMessage(error);
  }
  renderResourceTable();
}

async function loadReverseReferences(subject: string, version: number): Promise<void> {
  try {
    const response = await loadSchemaReferencedBy(subject, version);
    if (state.selectedSchemaSubject !== subject || state.selectedSchemaVersion !== version) return;
    if (response.error_message) throw new Error(response.error_message);
    schemaWorkspace.referencedBy = response.versions ?? [];
    schemaWorkspace.referencedByState = "ready";
  } catch (error) {
    if (state.selectedSchemaSubject !== subject || state.selectedSchemaVersion !== version) return;
    schemaWorkspace.referencedByState = "error";
    schemaWorkspace.referencedByError = errorMessage(error);
  }
}

export async function selectSchemaComparison(version: number | null): Promise<void> {
  const subject = state.selectedSchemaSubject;
  schemaWorkspace.compareVersion = version;
  schemaWorkspace.compareSchema = null;
  if (!subject || version === null) { renderResourceTable(); return; }
  renderResourceTable();
  try {
    const schema = await schemaFor(subject, version);
    if (state.selectedSchemaSubject === subject && schemaWorkspace.compareVersion === version) schemaWorkspace.compareSchema = schema;
  } catch (error) {
    state.schemaDetailError = errorMessage(error);
  }
  renderResourceTable();
}

export async function lookupSchemaID(value: string): Promise<void> {
  const id = Number(value);
  schemaWorkspace.lookupID = value.trim();
  schemaWorkspace.lookupResult = null;
  if (!Number.isInteger(id) || id < 0) {
    schemaWorkspace.lookupState = "error"; schemaWorkspace.lookupError = "Enter a non-negative schema ID"; renderResourceTable(); return;
  }
  schemaWorkspace.abort?.abort();
  const abort = new AbortController();
  schemaWorkspace.abort = abort; schemaWorkspace.lookupState = "loading"; schemaWorkspace.lookupError = ""; renderResourceTable();
  try {
    const response = await loadSchemaByID(id, abort.signal);
    if (abort.signal.aborted) return;
    if (response.error_message) throw new Error(response.error_message);
    schemaWorkspace.lookupResult = response;
    schemaWorkspace.lookupState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    schemaWorkspace.lookupState = "error"; schemaWorkspace.lookupError = errorMessage(error);
  } finally {
    if (schemaWorkspace.abort === abort) schemaWorkspace.abort = null;
  }
  renderResourceTable();
}

export async function navigateToSchema(subject: string, version: number): Promise<void> {
  resetSchemaWorkspaceSubject();
  state.filter = subject.toLowerCase();
  elements.topicFilter.value = subject;
  resetCurrentTablePage();
  await refreshSchemaRegistry();
  if (state.schemaSubjects.some((row) => row.name === subject)) {
    state.selectedSchemaSubject = subject;
    await selectSchemaVersion(version);
  }
}

async function schemaFor(subject: string, version: number) {
  const cached = schemaWorkspace.cache.get(schemaCacheKey(subject, version));
  if (cached) return cached;
  const response = await loadSchema(subject, version);
  if (response.error_message) throw new Error(response.error_message);
  cacheSchema(response.schema);
  return response.schema;
}

function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
