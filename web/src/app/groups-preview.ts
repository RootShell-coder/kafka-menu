import { loadEffectiveAccessPreview } from "../api/client";
import type { GroupAssignmentRow } from "../api/types";
import { renderResourceTable } from "./render";
import { state } from "./state";

export function principalKey(source: string, id: string): string {
  return `${source}\u0000${id}`;
}

export function principalLabel(key: string): string {
  const [source, id] = key.split("\u0000");
  const principal = state.identityPrincipals.find((item) => item.source === source && item.id === id);
  return principal?.email || principal?.username || (source.startsWith("oidc:") ? "OIDC user (email pending next login)" : `${source}/${id}`);
}

export function principalKeyFromAssignment(assignment: GroupAssignmentRow): string {
  return principalKey(assignment.principal_source, assignment.principal_id);
}

export function availablePreviewPrincipalKeys(): string[] {
  return [...new Set(state.groupAssignments.map(principalKeyFromAssignment))].sort();
}

export function selectInitialPreviewPrincipal(): void {
  const keys = availablePreviewPrincipalKeys();
  if (!state.selectedPreviewPrincipalKey || !keys.includes(state.selectedPreviewPrincipalKey)) {
    state.selectedPreviewPrincipalKey = keys[0] ?? null;
  }
}

export async function refreshPrincipalPreview(): Promise<void> {
  if (state.previewEffectiveAccessAbort) {
    state.previewEffectiveAccessAbort.abort();
  }
  const key = state.selectedPreviewPrincipalKey;
  if (!key) {
    resetPrincipalPreview();
    return;
  }
  const [source, id] = key.split("\u0000");
  const abort = new AbortController();
  state.previewEffectiveAccessAbort = abort;
  state.previewEffectiveAccessState = "loading";
  state.previewEffectiveAccessError = "";
  renderResourceTable();

  try {
    state.previewEffectiveAccess = await loadEffectiveAccessPreview(source, id, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.previewEffectiveAccessState = "ready";
    state.previewEffectiveAccessError = "";
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.previewEffectiveAccess = null;
    state.previewEffectiveAccessState = "error";
    state.previewEffectiveAccessError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.previewEffectiveAccessAbort === abort) {
      state.previewEffectiveAccessAbort = null;
    }
  }
}

export function resetPrincipalPreview(): void {
  if (state.previewEffectiveAccessAbort) {
    state.previewEffectiveAccessAbort.abort();
  }
  state.previewEffectiveAccessAbort = null;
  state.previewEffectiveAccess = null;
  state.previewEffectiveAccessState = "idle";
  state.previewEffectiveAccessError = "";
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
