import {
  loadSchema,
  loadSchemaCapabilities,
  loadSchemaGlobalConfig,
  loadSchemaReferencedBy,
  loadSchemaSubjectSummaries,
  loadSchemaSubjectConfig,
  loadSchemaSubjects,
  loadSchemaVersions,
} from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";
import { closeSchemaDialogs } from "./schema-dialog-lifecycle";
import { cacheSchema, resetSchemaWorkspace, resetSchemaWorkspaceSubject, schemaWorkspace } from "./schema-workspace-state";

export async function refreshSchemaRegistry(): Promise<void> {
  state.schemaAbort?.abort();
  const previousSubject = state.selectedSchemaSubject;
  const previousSubjects = state.schemaSubjects;
  const hasSnapshot = previousSubjects.length > 0;
  const abort = new AbortController();
  state.schemaAbort = abort;
  state.schemaState = hasSnapshot ? "ready" : "loading";
  state.schemaError = "";
  configureServerTable(state.schemaSubjects.length, "", ["name", "", "", "", "", ""], () => void refreshSchemaRegistry(), undefined, "schema-registry");
  renderResourceTable();

  try {
    const [subjects, globalConfig, capabilities] = await Promise.all([
      loadSchemaSubjects({ ...serverTableRequest(), filter: state.filter }, abort.signal),
      loadSchemaGlobalConfig(abort.signal),
      loadSchemaCapabilities(abort.signal).catch((error) => ({ schema_types: [], metadata_advertised: false, rule_set_advertised: false, normalize_advertised: false, restore_supported: false, restore_explanation: "", error_message: errorMessage(error), server_time: "" })),
    ]);
    if (abort.signal.aborted) {
      return;
    }
    state.schemaSubjects = preserveSchemaSummaries(previousSubjects, subjects.subjects ?? []);
    state.schemaEndpointStatus = subjects.endpoint_status || (subjects.error_message ? "offline" : "online");
    state.schemaGlobalCompatibility = globalConfig.level ?? "";
    state.schemaCapabilityTypes = capabilities.schema_types ?? [];
    state.schemaMetadataAdvertised = Boolean(capabilities.metadata_advertised);
    state.schemaRuleSetAdvertised = Boolean(capabilities.rule_set_advertised);
    state.schemaNormalizeAdvertised = Boolean(capabilities.normalize_advertised);
    state.schemaCapabilityError = capabilities.error_message ?? "";
    state.schemaRestoreSupported = Boolean(capabilities.restore_supported);
    state.schemaRestoreExplanation = capabilities.restore_explanation ?? "";
    state.schemaState = subjects.error_message ? "error" : "ready";
    state.schemaError = subjects.error_message || globalConfig.error_message || "";
    configureServerTable(subjects.total ?? 0, subjects.next_page_token ?? "", ["name", "", "", "", "", ""], () => void refreshSchemaRegistry(), undefined, "schema-registry");
    state.selectedSchemaSubject = state.schemaSubjects.some((item) => item.name === previousSubject) ? previousSubject : state.schemaSubjects[0]?.name ?? null;
    renderResourceTable();
    queueSchemaSubjectSummaries(state.schemaSubjects.map((subject) => subject.name));
    if (state.selectedSchemaSubject && state.schemaState !== "error") {
      void refreshSchemaSubject(state.selectedSchemaSubject);
    }
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.schemaSubjects = [];
    state.schemaEndpointStatus = "offline";
    state.selectedSchemaSubject = null;
    state.schemaState = "error";
    state.schemaError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.schemaAbort === abort) {
      state.schemaAbort = null;
    }
  }
}

export async function refreshSchemaSubject(subject: string): Promise<void> {
  abortSchemaDetail();
  const subjectChanged = state.selectedSchema?.subject !== subject;
  const hasSnapshot = state.selectedSchema?.subject === subject;
  const previousVersion = hasSnapshot ? state.selectedSchemaVersion : null;
  if (subjectChanged) resetSchemaWorkspaceSubject();
  const abort = new AbortController();
  state.schemaDetailAbort = abort;
  state.selectedSchemaSubject = subject;
  if (!hasSnapshot) {
    state.selectedSchemaVersion = null;
    state.selectedSchema = null;
    state.schemaVersions = [];
    state.schemaSubjectCompatibility = "";
    state.schemaSubjectCompatibilityInherited = false;
  }
  state.schemaDetailState = hasSnapshot ? "ready" : "loading";
  state.schemaDetailError = "";
  renderResourceTable();

  try {
    const [versions, subjectConfig] = await Promise.all([
      loadSchemaVersions(subject, abort.signal),
      loadSchemaSubjectConfig(subject, abort.signal),
    ]);
    if (abort.signal.aborted) {
      return;
    }
    state.schemaVersions = [...(versions.versions ?? [])].sort((a, b) => a - b);
    state.schemaSubjectCompatibility = subjectConfig.level ?? "";
    state.schemaSubjectCompatibilityInherited = Boolean(subjectConfig.inherited);
    state.selectedSchemaVersion = previousVersion !== null && state.schemaVersions.includes(previousVersion)
      ? previousVersion : state.schemaVersions[state.schemaVersions.length - 1] ?? null;
    state.schemaDetailError = versions.error_message || subjectConfig.error_message || "";
    if (state.schemaDetailError || state.selectedSchemaVersion === null) {
      state.schemaDetailState = state.schemaDetailError ? "error" : "ready";
      renderResourceTable();
      return;
    }

    const schema = await loadSchema(subject, state.selectedSchemaVersion, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.selectedSchema = schema.schema ?? null;
    if (state.selectedSchema) cacheSchema(state.selectedSchema);
    state.schemaDetailState = schema.error_message ? "error" : "ready";
    state.schemaDetailError = schema.error_message ?? "";
    renderResourceTable();
    schemaWorkspaceReferencesLoading();
    try {
      const referencedBy = await loadSchemaReferencedBy(subject, state.selectedSchemaVersion, abort.signal);
      if (abort.signal.aborted) return;
      schemaWorkspace.referencedBy = referencedBy.versions ?? [];
      schemaWorkspace.referencedByState = referencedBy.error_message ? "error" : "ready";
      schemaWorkspace.referencedByError = referencedBy.error_message ?? "";
    } catch (error) {
      if (error instanceof DOMException && error.name === "AbortError") return;
      schemaWorkspace.referencedByState = "error";
      schemaWorkspace.referencedByError = errorMessage(error);
    }
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.selectedSchema = null;
    state.schemaDetailState = "error";
    state.schemaDetailError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.schemaDetailAbort === abort) {
      state.schemaDetailAbort = null;
    }
  }
}

function schemaWorkspaceReferencesLoading(): void {
  schemaWorkspace.referencedBy = [];
  schemaWorkspace.referencedByState = "loading";
  schemaWorkspace.referencedByError = "";
  renderResourceTable();
}

function preserveSchemaSummaries(previous: typeof state.schemaSubjects, incoming: typeof state.schemaSubjects): typeof state.schemaSubjects {
  const existing = new Map(previous.map((subject) => [subject.name, subject]));
  return incoming.map((subject) => {
    const cached = existing.get(subject.name);
    return cached && cached.latest_version ? cached : subject;
  });
}

export function resetSchemaRegistry(): void {
  closeSchemaDialogs();
  if (state.schemaAbort) {
    state.schemaAbort.abort();
  }
  abortSchemaDetail();
  state.schemaSummaryAbort?.abort();
  state.schemaAbort = null;
  state.schemaSummaryAbort = null;
  state.schemaSummaryKey = "";
  state.schemaSummaryLoadedAt = 0;
  state.schemaSubjects = [];
  state.selectedSchemaSubject = null;
  state.schemaVersions = [];
  state.selectedSchemaVersion = null;
  state.selectedSchema = null;
  state.schemaGlobalCompatibility = "";
  state.schemaEndpointStatus = "unknown";
  state.schemaSubjectCompatibility = "";
  state.schemaSubjectCompatibilityInherited = false;
  state.schemaCapabilityTypes = [];
  state.schemaMetadataAdvertised = false;
  state.schemaRuleSetAdvertised = false;
  state.schemaNormalizeAdvertised = false;
  state.schemaCapabilityError = "";
  state.schemaRestoreSupported = false;
  state.schemaRestoreExplanation = "";
  state.schemaState = "idle";
  state.schemaDetailState = "idle";
  state.schemaError = "";
  state.schemaDetailError = "";
}

function queueSchemaSubjectSummaries(subjects: string[]): void {
  if (subjects.length === 0) return;
  const key = subjects.join("\u0000");
  if (key === state.schemaSummaryKey && Date.now() - state.schemaSummaryLoadedAt < 60000) return;
  state.schemaSummaryAbort?.abort();
  const abort = new AbortController();
  state.schemaSummaryAbort = abort;
  state.schemaSummaryKey = key;
  void loadSchemaSubjectSummaries(subjects, abort.signal).then((response) => {
    if (abort.signal.aborted || key !== state.schemaSummaryKey) return;
    const summaries = new Map((response.summaries ?? []).map((summary) => [summary.name, summary]));
    state.schemaSubjects = state.schemaSubjects.map((subject) => summaries.get(subject.name) ?? subject);
    state.schemaEndpointStatus = response.endpoint_status || (response.error_message ? "degraded" : "online");
    state.schemaSummaryLoadedAt = Date.now();
    if (state.activeScreen === "schema-registry") renderResourceTable();
  }).catch((error) => {
    if (error instanceof DOMException && error.name === "AbortError") return;
    if (key !== state.schemaSummaryKey) return;
    state.schemaEndpointStatus = "degraded";
    if (state.activeScreen === "schema-registry") renderResourceTable();
  }).finally(() => {
    if (state.schemaSummaryAbort === abort) state.schemaSummaryAbort = null;
  });
}

function abortSchemaDetail(): void {
  if (state.schemaDetailAbort) {
    state.schemaDetailAbort.abort();
  }
  state.schemaDetailAbort = null;
  resetSchemaWorkspace();
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
