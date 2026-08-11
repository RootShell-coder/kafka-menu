import type { EffectiveCapabilityRow, GroupAssignmentRow, IdentityPrincipalRow } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { renderGroupAssignmentControls } from "./groups-assign";
import { principalKey, refreshPrincipalPreview } from "./groups-preview";
import { state } from "./state";
import { renderAccessSimulator } from "./users-simulator";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderUsers(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void, rerender = () => renderUsers(renderTableHeader, appendDetail)): void {
  const rows = state.identityPrincipals;
  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["User", "Email", "Assigned role sets", "Resulting roles", "Last activity"]);

  if (state.groupsState === "loading") return appendEmptyRow("Loading users");
  if (state.groupsState === "error") return appendEmptyRow(state.groupsError);
  if (rows.length === 0) return appendEmptyRow("No Keycloak users have signed in yet");

  if (!rows.some((principal) => principalKey(principal.source, principal.id) === state.selectedIdentityPrincipalKey)) {
    state.selectedIdentityPrincipalKey = principalKey(rows[0].source, rows[0].id);
  }
  if (!rows.some((principal) => principalKey(principal.source, principal.id) === state.expandedIdentityPrincipalKey)) {
    state.expandedIdentityPrincipalKey = null;
  }
  for (const principal of rows) appendUserRow(principal, rerender);
  renderUserDetails(selectedPrincipal(rows), appendDetail);
}

function appendUserRow(principal: IdentityPrincipalRow, rerender: () => void): void {
  const key = principalKey(principal.source, principal.id);
  const assignments = assignmentsFor(principal);
  const row = document.createElement("tr");
  if (key === state.selectedIdentityPrincipalKey) row.className = "selected";
  row.innerHTML = `
    <td title="${escapeAttribute(principal.username || principal.email || "User")}">${escapeHTML(principal.username || principal.email || "User")} ${principal.suspended_at ? statusBadge("Suspended", "danger") : assignments.length === 0 ? statusBadge("No access", "warning") : statusBadge("Active", "success")}</td>
    <td title="${escapeAttribute(principal.email || "Email pending next login")}">${escapeHTML(principal.email || "Email pending next login")}</td>
    <td>${escapeHTML(groupNames(assignments))}</td>
    <td>${escapeHTML(roleNames(assignments))}</td>
    <td>${escapeHTML(formatActivity(principal.last_seen_at))}</td>`;
  bindSelectableRow(row, key === state.selectedIdentityPrincipalKey, () => {
    const collapse = state.expandedIdentityPrincipalKey === key;
    state.selectedIdentityPrincipalKey = key;
    state.selectedPreviewPrincipalKey = key;
    state.expandedIdentityPrincipalKey = collapse ? null : key;
    rerender();
    void refreshPrincipalPreview();
  });
  elements.topicsBody.append(row);
  if (state.expandedIdentityPrincipalKey === key) appendExpandedUser(principal);
}

function appendExpandedUser(principal: IdentityPrincipalRow): void {
  const row = document.createElement("tr");
  row.className = "user-expanded-row";
  const cell = document.createElement("td");
  cell.colSpan = 5;
  const header = document.createElement("header");
  header.className = "user-expanded-header";
  const heading = document.createElement("div");
  const title = document.createElement("strong");
  title.textContent = principal.email || principal.username || "OIDC user";
  const hint = document.createElement("span");
  hint.textContent = "Manage this user's roles, access and sessions";
  heading.append(title, hint);
  const close = document.createElement("button");
  close.type = "button";
  close.className = "action-button";
  close.textContent = "Close";
  close.addEventListener("click", () => {
    state.expandedIdentityPrincipalKey = null;
    row.remove();
  });
  header.append(heading, close);
  const controls = document.createElement("div");
  controls.className = "user-inline-controls";
  if (hasCapability("user_admin.update")) renderGroupAssignmentControls(controls, principal);
  if (hasCapability("user_admin.read")) renderAccessSimulator(controls, principal);
  cell.append(header, controls);
  row.append(cell);
  elements.topicsBody.append(row);
}

function renderUserDetails(principal: IdentityPrincipalRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.parentElement?.querySelector(".selected-user-summary")?.remove();
  elements.detailsList.replaceChildren();
  elements.detailsActions.replaceChildren();
  if (!principal) return appendDetail("State", "No selected user");
  const assignments = assignmentsFor(principal);
  const heading = document.createElement("div");
  heading.className = "selected-user-summary";
  const title = document.createElement("strong");
  title.textContent = principal.email || principal.username || "OIDC user";
  const identity = document.createElement("span");
  identity.textContent = principal.username || "Keycloak";
  heading.append(title, identity);
  elements.detailsList.before(heading);
  appendDetail("Username", principal.username || "-");
  appendDetail("Email", principal.email || "Pending next Keycloak login");
  appendDetail("State", principal.suspended_at ? `Suspended ${new Date(principal.suspended_at).toLocaleString()}` : "Active");
  appendDetail("Assigned role sets", groupNames(assignments));
  appendDetail("Resulting roles", roleNames(assignments));
  appendDetail("First seen", principal.created_at || "-");
  appendDetail("Last seen", principal.last_seen_at ? new Date(principal.last_seen_at).toLocaleString() : "Never");
  appendDetail("Active sessions", String(principal.active_sessions ?? 0));
  appendEffectiveAccess(appendDetail);
}

function formatActivity(value: string | undefined): string {
  return value ? new Date(value).toLocaleString() : "Never";
}

function appendEffectiveAccess(appendDetail: (label: string, value: string) => void): void {
  if (state.previewEffectiveAccessState === "loading") return appendDetail("Effective access", "Loading");
  if (state.previewEffectiveAccessState === "error") return appendDetail("Effective access", state.previewEffectiveAccessError || "Failed");
  const effective = state.previewEffectiveAccess;
  if (!effective) return appendDetail("Effective access", "Select the user to load");
  appendDetail("Allowed capabilities", String(effective.capabilities.filter((item) => item.allowed).length));
  appendDetail("Denied capabilities", deniedSummary(effective.capabilities));
}

function selectedPrincipal(rows: IdentityPrincipalRow[]): IdentityPrincipalRow | null {
  return rows.find((principal) => principalKey(principal.source, principal.id) === state.selectedIdentityPrincipalKey) ?? null;
}

function assignmentsFor(principal: IdentityPrincipalRow): GroupAssignmentRow[] {
  return state.groupAssignments.filter((item) => item.principal_source === principal.source && item.principal_id === principal.id);
}

function groupNames(assignments: GroupAssignmentRow[]): string {
  if (assignments.length === 0) return "-";
  return assignments.map((assignment) => state.accessGroups.find((group) => group.id === assignment.group_id)?.name || assignment.group_id).join(", ");
}

function roleNames(assignments: GroupAssignmentRow[]): string {
  const names = new Set<string>();
  for (const assignment of assignments) {
    const group = state.accessGroups.find((item) => item.id === assignment.group_id);
    for (const binding of group?.role_bindings ?? []) {
      names.add(state.accessRoles.find((role) => role.id === binding.role_id)?.name || binding.role_id);
    }
  }
  return names.size === 0 ? "-" : [...names].join(", ");
}

function deniedSummary(capabilities: EffectiveCapabilityRow[]): string {
  const denied = capabilities.filter((item) => !item.allowed);
  return denied.length === 0 ? "0" : `${denied.length} (${denied.slice(0, 4).map((item) => item.name).join(", ")})`;
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="5" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  elements.detailsList.replaceChildren();
  elements.detailsActions.replaceChildren();
}
