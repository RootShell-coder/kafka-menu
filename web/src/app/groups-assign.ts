import { deleteIdentityPrincipal, replacePrincipalGroups } from "../api/client";
import type { IdentityPrincipalRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { dispatchGroupAssignmentChanged } from "./events";
import { setStatus } from "./render";
import { state } from "./state";
import { matchesAccessProfile, summarizeAccessProfile } from "./access-profile-summary";
import { revokeIdentityPrincipalSessions, setIdentityPrincipalSuspended } from "../api/users";

export function renderGroupAssignmentControls(container: HTMLElement, principal: IdentityPrincipalRow): void {
  const profiles = document.createElement("fieldset");
  profiles.className = "access-profile-picker";
  const legend = document.createElement("legend");
  legend.textContent = "Assign role sets";
  const help = document.createElement("p");
  help.className = "access-profile-help";
  help.textContent = "Choose one or more role sets. Review the resulting roles, permissions and resource scope before saving.";
  const search = document.createElement("input");
  search.type = "search";
  search.className = "access-profile-search";
  search.placeholder = "Find role set, role, permission or scope";
  search.autocomplete = "off";
  const options = document.createElement("div");
  options.className = "access-profile-options";
  profiles.append(legend, help, search, options);
  const assigned = new Set(assignmentsForKey(principalKey(principal)).map((item) => item.group_id));
  for (const group of state.accessGroups.filter((item) => item.id !== "root")) {
    const label = document.createElement("label");
    label.className = "access-profile-option";
    label.dataset.groupId = group.id;
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.name = "access-profile";
    checkbox.value = group.id;
    checkbox.checked = assigned.has(group.id);
    const text = document.createElement("span");
    const name = document.createElement("strong");
    name.textContent = group.name || group.id;
    const description = document.createElement("small");
    description.textContent = group.description || "No description";
    const roleSummary = document.createElement("span");
    roleSummary.className = "access-profile-roles";
    roleSummary.textContent = profileRoleSummary(group);
    const scopeSummary = document.createElement("small");
    scopeSummary.textContent = profilePermissionSummary(group);
    text.append(name, description, roleSummary, scopeSummary);
    label.append(checkbox, text);
    options.append(label);
  }
  search.addEventListener("input", () => filterOptions(options, search.value));

  const key = principalKey(principal);
  const assignButton = actionButton("Save roles", () => void saveSelected(key, selectedProfileIDs(profiles)));
  const removeButton = actionButton("Remove access", () => void saveSelected(key, []), true);
  removeButton.disabled = assigned.size === 0;
  const deleteButton = actionButton("Delete user", () => void deleteUser(key), true);
  const statusButton = actionButton(principal.suspended_at ? "Activate" : "Suspend", () => void changeStatus(key, !principal.suspended_at), !principal.suspended_at);
  const revokeButton = actionButton("Revoke sessions", () => void revokeSessions(key), true);
  revokeButton.disabled = (principal.active_sessions ?? 0) === 0;
  const actions = document.createElement("div");
  actions.className = "user-inline-actions";
  actions.append(assignButton, removeButton, statusButton, revokeButton, deleteButton);
  container.append(actions, profiles);
}

async function changeStatus(key: string, suspended: boolean): Promise<void> {
  const principal = principalForKey(key); if (!principal) return;
  const confirmed = await confirmDangerAction({title: suspended ? "Suspend user" : "Activate user", message: `${suspended ? "Suspend" : "Activate"} ${principalLabel(principal)}?${suspended ? " Active Kafka Menu sessions will be revoked." : " Existing Role Sets will become effective after the next login."}`, confirmLabel: suspended ? "Suspend" : "Activate"});
  if (!confirmed) return;
  try { await setIdentityPrincipalSuspended(principal.source, principal.id, suspended); setStatus(`${principalLabel(principal)} ${suspended ? "suspended" : "activated"}`); dispatchGroupAssignmentChanged(); }
  catch (error) { setStatus(errorMessage(error)); }
}

async function revokeSessions(key: string): Promise<void> {
  const principal = principalForKey(key); if (!principal) return;
  const confirmed = await confirmDangerAction({title:"Revoke user sessions", message:`Sign out ${principalLabel(principal)} from every active Kafka Menu session?`, confirmLabel:"Revoke sessions"});
  if (!confirmed) return;
  try { const revoked = await revokeIdentityPrincipalSessions(principal.source, principal.id); setStatus(`Revoked ${revoked} session(s) for ${principalLabel(principal)}`); dispatchGroupAssignmentChanged(); }
  catch (error) { setStatus(errorMessage(error)); }
}

async function deleteUser(key: string): Promise<void> {
	const principal = principalForKey(key); if (!principal) return;
	const confirmed = await confirmDangerAction({title:"Delete user from Kafka Menu",message:`Delete ${principalLabel(principal)} and all local role and cluster assignments? The Keycloak account will not be deleted.`,confirmLabel:"Delete user",requiredText:principal.email || `${principal.source}/${principal.id}`});
	if (!confirmed) return;
	try {
		await deleteIdentityPrincipal(principal.source, principal.id, principal.email || `${principal.source}/${principal.id}`);
		state.selectedIdentityPrincipalKey = null; state.selectedPreviewPrincipalKey = null; state.expandedIdentityPrincipalKey = null;
		setStatus(`Deleted ${principalLabel(principal)} from Kafka Menu`);
		dispatchGroupAssignmentChanged();
	} catch (error) { setStatus(errorMessage(error)); }
}

async function saveSelected(key: string, groupIDs: string[]): Promise<void> {
  const principal = principalForKey(key);
  if (!principal) {
    return;
  }
  const confirmed = await confirmDangerAction({
    title: "Change user access",
    message: accessChangeMessage(principal, groupIDs),
    confirmLabel: "Save roles",
  });
  if (!confirmed) {
    return;
  }
  try {
    await replacePrincipalGroups(principal.source, principal.id, groupIDs);
    setStatus(`Saved ${groupIDs.length} access profile(s) for ${principalLabel(principal)}`);
    dispatchGroupAssignmentChanged();
  } catch (error) {
    setStatus(errorMessage(error));
  }
}

function accessChangeMessage(principal: IdentityPrincipalRow, groupIDs: string[]): string {
  const current = new Set(assignmentsForKey(principalKey(principal)).map((item) => item.group_id));
  const next = new Set(groupIDs);
  const added = groupIDs.filter((id) => !current.has(id));
  const removed = [...current].filter((id) => !next.has(id));
  const parts = [`Change Role Sets for ${principalLabel(principal)}.`];
  if (added.length) parts.push(`Access expansion: add ${profileNames(added)}.`);
  if (removed.length) parts.push(`Access reduction: remove ${profileNames(removed)}.`);
  if (groupIDs.length === 0) parts.push("The user will no longer be able to use Kafka Menu.");
  const unrestricted = added.filter((id) => {
    const group = state.accessGroups.find((item) => item.id === id);
    return group && summarizeAccessProfile(group, state.accessRoles).scopes.length === 0;
  });
  if (unrestricted.length) parts.push(`Warning: unrestricted target scope in ${profileNames(unrestricted)}.`);
  return parts.join(" ");
}

function principalForKey(key: string): IdentityPrincipalRow | null {
  return state.identityPrincipals.find((principal) => principalKey(principal) === key) ?? null;
}

function assignmentsForKey(key: string) {
  const principal = principalForKey(key);
  return principal ? state.groupAssignments.filter((assignment) => assignment.principal_source === principal.source && assignment.principal_id === principal.id) : [];
}

function selectedProfileIDs(container: HTMLElement): string[] {
  return Array.from(container.querySelectorAll<HTMLInputElement>('input[name="access-profile"]:checked'), (input) => input.value);
}

function profileRoleSummary(group: (typeof state.accessGroups)[number]): string {
  const summary = summarizeAccessProfile(group, state.accessRoles);
  return summary.roleNames.length ? `Roles: ${summary.roleNames.join(", ")}` : "No roles assigned";
}

function profilePermissionSummary(group: (typeof state.accessGroups)[number]): string {
  const summary = summarizeAccessProfile(group, state.accessRoles);
  const parts = [summary.permissions.length ? `${summary.permissions.length} permissions` : "No permissions"];
  if (summary.permissions.length) parts.push(`Allows: ${summary.permissions.join(", ")}`);
  if (summary.scopes.length) parts.push(`Scope: ${summary.scopes.join("; ")}`);
  if (group.readonly) parts.push("Built in");
  return parts.join(" · ");
}

function filterOptions(container: HTMLElement, query: string): void {
  for (const option of container.querySelectorAll<HTMLElement>(".access-profile-option")) {
    const group = state.accessGroups.find((item) => item.id === option.dataset.groupId);
    option.hidden = !group || !matchesAccessProfile(group, state.accessRoles, query);
  }
}

function profileNames(groupIDs: string[]): string {
  return groupIDs.map((id) => state.accessGroups.find((group) => group.id === id)?.name || id).join(", ");
}

function principalKey(principal: IdentityPrincipalRow): string {
  return `${principal.source}\u0000${principal.id}`;
}

function principalLabel(principal: IdentityPrincipalRow): string {
	if (principal.email) return principal.username && principal.username.toLowerCase() !== principal.email.toLowerCase() ? `${principal.email} (${principal.username})` : principal.email;
	return principal.username || (principal.source.startsWith("oidc:") ? "OIDC user (email pending next login)" : `${principal.source}/${principal.id}`);
}

function actionButton(label: string, handler: () => void, danger = false): HTMLButtonElement {
  const button = document.createElement("button");
  button.type = "button";
  button.className = `action-button${danger ? " danger" : ""}`;
  button.textContent = label;
  button.addEventListener("click", handler);
  return button;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
