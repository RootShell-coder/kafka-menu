import type { AccessGroupRow, CapabilityGrantRow, GroupAssignmentRow } from "../api/types";
import { elements } from "./dom";
import { renderScreenActions } from "./screen-actions";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderGroups(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void, rerender = () => renderGroups(renderTableHeader, appendDetail)): void {
  const rows = state.accessGroups.filter((group) => {
    if (!state.filter) {
      return true;
    }
    return [
      group.id,
      group.name,
      group.description,
      group.kind,
      group.owner_source,
      group.owner_id,
      group.readonly ? "readonly" : "editable",
      group.local_only ? "local" : "external",
      group.capabilities.map((grant) => grant.capability).join(" "),
    ].some((value) => value.toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Group", "Kind", "Capabilities", "Assignments", "Read only", "Local only"]);

  if (state.groupsState === "loading") {
    appendEmptyRow("Loading groups");
    renderGroupDetails(null, appendDetail);
    return;
  }

  if (state.groupsState === "error") {
    appendEmptyRow(state.groupsError);
    renderGroupDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No groups");
    renderGroupDetails(null, appendDetail);
    return;
  }

  if (!rows.some((group) => group.id === state.selectedAccessGroupID)) {
    state.selectedAccessGroupID = rows[0]?.id ?? null;
  }

  for (const group of rows) {
    const row = document.createElement("tr");
    if (group.id === state.selectedAccessGroupID) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(group.name || group.id)}">${escapeHTML(group.name || group.id)}</td>
      <td>${escapeHTML(group.kind || "-")}</td>
      <td>${group.capabilities.length}</td>
      <td>${assignmentsForGroup(group.id).length}</td>
      <td>${group.readonly ? statusBadge("Read only", "warning") : statusBadge("Editable", "success")}</td>
      <td>${group.local_only ? statusBadge("Local", "neutral") : "-"}</td>
    `;
    bindSelectableRow(row, group.id === state.selectedAccessGroupID, () => {
      state.selectedAccessGroupID = group.id;
      rerender();
      renderScreenActions();
    });
    elements.topicsBody.append(row);
  }

  const selectedGroup = rows.find((group) => group.id === state.selectedAccessGroupID) ?? null;
  renderGroupDetails(selectedGroup, appendDetail);
  renderGroupActions();
}

function renderGroupDetails(group: AccessGroupRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!group) {
    appendDetail("State", state.groupsState === "idle" ? "Not loaded" : "No selected row");
    return;
  }

  appendDetail("Group ID", group.id || "-");
  appendDetail("Name", group.name || "-");
  appendDetail("Kind", group.kind || "-");
  appendDetail("Definition version", String(group.version || 1));
  appendDetail("Owner", group.owner_source && group.owner_id ? `${group.owner_source}:${group.owner_id}` : "-");
  appendDetail("Description", group.description || "-");
  appendDetail("Read only", group.readonly ? "Read only" : "Editable");
  appendDetail("Local only", group.local_only ? "Local only" : "No");
  appendDetail("Capabilities", capabilitySummary(group.capabilities));
  appendDetail("Role bindings", (group.role_bindings ?? []).map((binding) => binding.role_id).join(", ") || "-");
  appendDetail("Writable capabilities", writableCapabilitySummary(group.capabilities));
  appendDetail("Scopes", scopeSummary(group.capabilities));
  appendDetail("Assigned principals", assignmentSummary(assignmentsForGroup(group.id)));
}

function renderGroupActions(): void {
  elements.detailsActions.replaceChildren();
}

function assignmentsForGroup(groupID: string): GroupAssignmentRow[] {
  return state.groupAssignments.filter((assignment) => assignment.group_id === groupID);
}

function capabilitySummary(grants: CapabilityGrantRow[]): string {
  if (grants.length === 0) {
    return "-";
  }
  return grants
    .map((grant) => grant.capability)
    .slice(0, 12)
    .join(", ");
}

function writableCapabilitySummary(grants: CapabilityGrantRow[]): string {
  const grantNames = new Set(grants.map((grant) => grant.capability));
  const writable = state.accessCapabilities
    .filter((capability) => capability.requires_writable_cluster && grantNames.has(capability.name))
    .map((capability) => capability.name);
  return writable.length > 0 ? writable.slice(0, 8).join(", ") : "-";
}

function scopeSummary(grants: CapabilityGrantRow[]): string {
  const scoped = grants
    .filter((grant) => scopeParts(grant).length > 0)
    .map((grant) => `${grant.capability}: ${scopeParts(grant).join("; ")}`);
  return scoped.length > 0 ? scoped.slice(0, 4).join(" | ") : "all targets";
}

function scopeParts(grant: CapabilityGrantRow): string[] {
  const parts: string[] = [];
  appendScopePart(parts, "clusters", grant.cluster_ids);
  appendScopePart(parts, "topics", grant.topic_patterns);
  appendScopePart(parts, "groups", grant.consumer_group_patterns);
  appendScopePart(parts, "subjects", grant.schema_subject_patterns);
  appendScopePart(parts, "ksqlDB", grant.ksqldb_object_patterns);
  return parts;
}

function appendScopePart(parts: string[], label: string, values: string[] | undefined): void {
  if (values && values.length > 0) {
    parts.push(`${label}=${values.join(",")}`);
  }
}

function assignmentSummary(assignments: GroupAssignmentRow[]): string {
  if (assignments.length === 0) {
    return "-";
  }
  return assignments.map((assignment) => {
    const principal = state.identityPrincipals.find((item) => item.source === assignment.principal_source && item.id === assignment.principal_id);
    return principal?.email || principal?.username || "OIDC user";
  }).join(", ");
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}
