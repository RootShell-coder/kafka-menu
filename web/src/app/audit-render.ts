import type { AuditEventRow } from "../api/types";
import { elements } from "./dom";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

type TableHeaderRenderer = (labels: string[], sortableColumns?: ReadonlySet<number>) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderAuditLog(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
  const rows = state.auditEvents;

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Time", "Principal", "Cluster", "Operation", "Target", "Result"], new Set([0]));

  if (state.auditState === "loading") {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">Loading audit events</td>`;
    elements.topicsBody.append(row);
    renderAuditDetails(null, appendDetail);
    return;
  }

  if (state.auditState === "error") {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(state.auditError)}</td>`;
    elements.topicsBody.append(row);
    renderAuditDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">No audit events</td>`;
    elements.topicsBody.append(row);
    renderAuditDetails(null, appendDetail);
    return;
  }

  if (!rows.some((event) => auditEventKey(event) === state.selectedAuditEventKey)) {
    state.selectedAuditEventKey = rows[0] ? auditEventKey(rows[0]) : null;
  }

  for (const event of rows) {
    const key = auditEventKey(event);
    const row = document.createElement("tr");
    if (key === state.selectedAuditEventKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td>${escapeHTML(formatTimestamp(event.time))}</td>
      <td title="${escapeAttribute(event.principal || "")}">${escapeHTML(event.principal_username || event.principal || "-")}</td>
      <td title="${escapeAttribute(event.cluster)}">${escapeHTML(event.cluster || "-")}</td>
      <td title="${escapeAttribute(event.operation)}">${escapeHTML(event.operation || "-")}</td>
      <td title="${escapeAttribute(event.target)}">${escapeHTML(event.target || "-")}</td>
      <td>${escapeHTML(event.result || "-")}</td>
    `;
    bindSelectableRow(row, key === state.selectedAuditEventKey, () => {
      state.selectedAuditEventKey = key;
      renderAuditLog(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderAuditDetails(rows.find((event) => auditEventKey(event) === state.selectedAuditEventKey) ?? null, appendDetail);
}
function renderAuditDetails(event: AuditEventRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  if (!event) {
    appendDetail("State", state.auditState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Time", formatTimestamp(event.time));
  appendDetail("Event ID", event.id ? String(event.id) : "-");
  appendDetail("Cluster", event.cluster || "-");
  appendDetail("Operation", event.operation || "-");
  appendDetail("Target", event.target || "-");
  appendDetail("Result", event.result || "-");
  appendDetail("Principal", event.principal || "-");
  appendDetail("Username", event.principal_username || "-");
  if (event.principal_email) {
    appendDetail("Email", event.principal_email);
  }
  appendDetail("Effective group", event.effective_group_id || "-");
  appendDetail("Capability", event.capability || "-");
  appendDetail("Decision", event.decision_code || "-");
  appendDetail("Decision reason", event.decision_reason || "-");
  appendDetail("Request ID", event.request_id || "-");
  appendDetail("Session ID", event.session_id || "-");
  appendDetail("Remote address", event.remote_address || "-");
  if (event.error_message) {
    appendDetail("Error", event.error_message);
  }
}
function auditEventKey(event: AuditEventRow): string {
  return event.id ? String(event.id) : `${event.request_id || event.time}\u0000${event.operation}\u0000${event.target}`;
}

function formatTimestamp(value: string): string { const date = new Date(value); return Number.isNaN(date.getTime()) ? value : date.toLocaleString(); }
