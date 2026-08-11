import { assignClusterMember, loadClusterMembers, loadIdentityPrincipals, removeClusterMember } from "../api/client";
import type { IdentityPrincipalRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { clusterMembersUpdatedEvent } from "./events";
import { setStatus } from "./render";
import { state } from "./state";
import { requestMutationRefresh } from "./session-refresh-watcher";

export async function refreshClusterMembers(clusterID: string): Promise<void> {
  if (!canManageClusterMembers()) {
    resetClusterMembers();
    return;
  }
  state.clusterMembersAbort?.abort();
  const abort = new AbortController();
  state.clusterMembersAbort = abort;
  state.clusterMembersState = "loading";
  state.clusterMembersError = "";
  try {
    const [members, principals] = await Promise.all([
      loadClusterMembers(clusterID, abort.signal),
    loadIdentityPrincipals({ pageSize: 500, pageToken: "", filter: "", sort: "email", order: "asc" }, abort.signal),
    ]);
    if (abort.signal.aborted) return;
    state.clusterMembers = members.members ?? [];
    state.identityPrincipals = principals.principals ?? [];
    state.clusterMembersState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.clusterMembers = [];
    state.clusterMembersState = "error";
    state.clusterMembersError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.clusterMembersAbort === abort) state.clusterMembersAbort = null;
    window.dispatchEvent(new Event(clusterMembersUpdatedEvent));
  }
}

export async function assignSelectedClusterMember(principalKey: string): Promise<void> {
  const clusterID = state.selectedClusterID;
  const principal = principalFromKey(principalKey);
  if (!clusterID || !principal) return;
  try {
    await assignClusterMember(clusterID, principal.source, principal.id);
    setStatus(`Assigned ${principalLabel(principal)} to cluster`);
    await refreshClusterMembers(clusterID);
    requestMutationRefresh();
  } catch (error) {
    setStatus(error instanceof Error ? error.message : String(error));
  }
}

export async function removeSelectedClusterMember(principalKey: string): Promise<void> {
  const clusterID = state.selectedClusterID;
  const principal = principalFromKey(principalKey);
  if (!clusterID || !principal) return;
  const confirmed = await confirmDangerAction({
    title: "Remove cluster member",
    message: `Remove ${principalLabel(principal)} from this cluster? Their affected session selection will be cleared.`,
    confirmLabel: "Remove",
  });
  if (!confirmed) return;
  try {
    await removeClusterMember(clusterID, principal.source, principal.id);
    setStatus(`Removed ${principalLabel(principal)} from cluster`);
    await refreshClusterMembers(clusterID);
    requestMutationRefresh();
  } catch (error) {
    setStatus(error instanceof Error ? error.message : String(error));
  }
}

export function canManageClusterMembers(): boolean {
  const groupID = state.effectiveAccess?.group.id;
  return groupID === "root" || groupID === "admin";
}

export function principalKey(principal: Pick<IdentityPrincipalRow, "source" | "id">): string {
  return `${principal.source}\u0000${principal.id}`;
}

export function principalLabel(principal: Pick<IdentityPrincipalRow, "source" | "id" | "username" | "email">): string {
	if (principal.email) return principal.username && principal.username.toLowerCase() !== principal.email.toLowerCase() ? `${principal.email} (${principal.username})` : principal.email;
	return principal.username || (principal.source.startsWith("oidc:") ? "OIDC user (email pending next login)" : `${principal.source}/${principal.id}`);
}

function principalFromKey(key: string): IdentityPrincipalRow | null {
  return state.identityPrincipals.find((principal) => principalKey(principal) === key) ?? null;
}

export function resetClusterMembers(): void {
  state.clusterMembersAbort?.abort();
  state.clusterMembersAbort = null;
  state.clusterMembers = [];
  state.clusterMembersState = "idle";
  state.clusterMembersError = "";
}
