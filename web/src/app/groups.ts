import { loadAccessCapabilities, loadAccessGroups, loadAccessRoles, loadClusters, loadEffectiveAccess, loadIdentityPrincipals } from "../api/client";
import { refreshPrincipalPreview, resetPrincipalPreview, selectInitialPreviewPrincipal } from "./groups-preview";
import { render, renderResourceTable } from "./render";
import { state } from "./state";
import { clearServerTable, configureServerTable, serverTableRequest } from "./table-view";
import { restoreUserFilters } from "./users-filters";

export async function refreshGroups(): Promise<void> {
  restoreUserFilters();
  const selectedPrincipalKey = state.selectedIdentityPrincipalKey;
  resetGroups();
  const abort = new AbortController();
  state.groupsAbort = abort;
  state.groupsState = "loading";
  state.groupsError = "";
  renderResourceTable();

  try {
    const [capabilities, groups, roles, effective, principals, clusters] = await Promise.all([
      loadAccessCapabilities(abort.signal),
      loadAccessGroups(abort.signal),
      loadAccessRoles(abort.signal),
      loadEffectiveAccess(abort.signal),
      loadPrincipalsOptional(abort.signal),
      loadClustersOptional(abort.signal),
    ]);
    if (abort.signal.aborted) {
      return;
    }
    state.accessCapabilities = capabilities.capabilities ?? [];
    state.accessGroups = groups.groups ?? [];
    state.accessRoles = roles.roles ?? [];
    state.effectiveAccess = effective;
    state.groupAssignments = principals.flatMap((principal) => (principal.group_ids ?? []).map((groupID) => ({principal_source: principal.source, principal_id: principal.id, group_id: groupID})));
    state.identityPrincipals = principals;
    if (clusters) state.clusters = clusters;
    const principalKeys = principals.map((principal) => `${principal.source}\u0000${principal.id}`);
    state.selectedIdentityPrincipalKey = selectedPrincipalKey;
    if (!state.selectedIdentityPrincipalKey || !principalKeys.includes(state.selectedIdentityPrincipalKey)) {
      state.selectedIdentityPrincipalKey = principalKeys[0] ?? null;
    }
    selectInitialPreviewPrincipal();
    if (state.activeScreen === "users") {
      state.selectedPreviewPrincipalKey = state.selectedIdentityPrincipalKey;
    }
    state.selectedAccessGroupID = state.accessGroups[0]?.id ?? null;
    state.selectedAccessRoleID = state.accessRoles[0]?.id ?? null;
    state.groupsState = "ready";
    state.groupsError = "";
    render();
    await refreshPrincipalPreview();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.accessCapabilities = [];
    state.accessGroups = [];
    state.accessRoles = [];
    state.groupAssignments = [];
    state.identityPrincipals = [];
    state.selectedIdentityPrincipalKey = null;
    state.selectedPreviewPrincipalKey = null;
    resetPrincipalPreview();
    state.selectedAccessGroupID = null;
    state.selectedAccessRoleID = null;
    state.groupsState = "error";
    state.groupsError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.groupsAbort === abort) {
      state.groupsAbort = null;
    }
  }
}

export function resetGroups(): void {
  if (state.groupsAbort) {
    state.groupsAbort.abort();
  }
  state.groupsAbort = null;
  state.accessGroups = [];
  state.accessRoles = [];
  state.accessCapabilities = [];
  state.groupAssignments = [];
  state.identityPrincipals = [];
  state.selectedIdentityPrincipalKey = null;
  state.selectedPreviewPrincipalKey = null;
  resetPrincipalPreview();
  state.selectedAccessGroupID = null;
  state.selectedAccessRoleID = null;
  state.groupsState = "idle";
  state.groupsError = "";
}

async function loadClustersOptional(signal: AbortSignal) {
  try {
    const response = await loadClusters(signal);
    return response.clusters ?? [];
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") throw error;
    return null;
  }
}

async function loadPrincipalsOptional(signal: AbortSignal) {
  try {
    const request = state.usersView === "users"
      ? { ...serverTableRequest(), filter: principalDirectoryFilter() }
      : { pageSize: 500, pageToken: "", filter: "", sort: "email", order: "asc" as const };
    const response = await loadIdentityPrincipals(request, signal);
    if (state.usersView === "users") configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["username", "email", "groups", "groups", "last_seen"], () => void refreshGroups(), undefined, "users");
    else clearServerTable("users");
    return response.principals ?? [];
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      throw error;
    }
    if (state.activeScreen === "users") throw error;
    return [];
  }
}

function principalDirectoryFilter(): string {
  const access = state.userAccessFilter === "all" ? "" : `access:${state.userAccessFilter}`;
  const roleSet = state.userRoleSetFilter ? `role_set:${state.userRoleSetFilter}` : "";
  const cluster = state.userClusterFilter ? `cluster:${state.userClusterFilter}` : "";
  return [access, roleSet, cluster, state.filter.trim()].filter(Boolean).join(" ");
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
