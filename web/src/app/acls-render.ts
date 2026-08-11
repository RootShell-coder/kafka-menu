import type { ACLRow } from "../api/types";
import { elements } from "./dom";
import { aclKey } from "./acls";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

export function renderACLs(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.acls.filter((acl) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(acl).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Resource", "Name", "Pattern", "Principal", "Host", "Operation", "Permission"]);

  if (state.aclsState === "loading") {
    appendEmptyRow("Loading ACLs");
    renderACLDetails(null, appendDetail);
    return;
  }

  if (state.aclsState === "error") {
    appendEmptyRow(state.aclsError);
    renderACLDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No ACLs");
    renderACLDetails(null, appendDetail);
    return;
  }

  if (!rows.some((acl) => aclKey(acl) === state.selectedACLKey)) {
    state.selectedACLKey = rows[0] ? aclKey(rows[0]) : null;
  }

  for (const acl of rows) {
    const key = aclKey(acl);
    const row = document.createElement("tr");
    if (key === state.selectedACLKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td>${escapeHTML(acl.resource_type || "-")}</td>
      <td title="${escapeAttribute(acl.resource_name)}">${escapeHTML(acl.resource_name || "-")}</td>
      <td>${escapeHTML(acl.pattern_type || "-")}</td>
      <td title="${escapeAttribute(acl.principal)}">${escapeHTML(acl.principal || "-")}</td>
      <td>${escapeHTML(acl.host || "-")}</td>
      <td>${escapeHTML(acl.operation || "-")}</td>
      <td>${escapeHTML(acl.permission_type || "-")}</td>
    `;
    bindSelectableRow(row, key === state.selectedACLKey, () => {
      state.selectedACLKey = key;
      renderACLs(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderACLDetails(rows.find((acl) => aclKey(acl) === state.selectedACLKey) ?? null, appendDetail);
}

function renderACLDetails(acl: ACLRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!acl) {
    appendDetail("State", state.aclsState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Resource type", acl.resource_type || "-");
  appendDetail("Resource name", acl.resource_name || "-");
  appendDetail("Pattern", acl.pattern_type || "-");
  appendDetail("Principal", acl.principal || "-");
  appendDetail("Host", acl.host || "-");
  appendDetail("Operation", acl.operation || "-");
  appendDetail("Permission", acl.permission_type || "-");
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="7" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}
