import type { ReassignmentRow } from "../api/types";
import { elements } from "./dom";
import { reassignmentKey } from "./reassignments";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

export function renderReassignments(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.reassignments.filter((reassignment) => {
    if (!state.filter) {
      return true;
    }
    return [
      reassignment.topic,
      reassignment.partition,
      replicaList(reassignment.replicas),
      replicaList(reassignment.adding_replicas),
      replicaList(reassignment.removing_replicas),
    ].some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Topic", "Partition", "Replicas", "Adding", "Removing", "Progress"]);

  if (state.reassignmentsState === "loading") {
    appendEmptyRow("Loading reassignments");
    renderReassignmentDetails(null, appendDetail);
    return;
  }

  if (state.reassignmentsState === "error") {
    appendEmptyRow(state.reassignmentsError);
    renderReassignmentDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No active reassignments");
    renderReassignmentDetails(null, appendDetail);
    return;
  }

  if (!rows.some((reassignment) => reassignmentKey(reassignment) === state.selectedReassignmentKey)) {
    state.selectedReassignmentKey = rows[0] ? reassignmentKey(rows[0]) : null;
  }

  for (const reassignment of rows) {
    const key = reassignmentKey(reassignment);
    const row = document.createElement("tr");
    if (key === state.selectedReassignmentKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(reassignment.topic)}">${escapeHTML(reassignment.topic || "-")}</td>
      <td>${reassignment.partition}</td>
      <td>${escapeHTML(replicaList(reassignment.replicas))}</td>
      <td>${escapeHTML(replicaList(reassignment.adding_replicas))}</td>
      <td>${escapeHTML(replicaList(reassignment.removing_replicas))}</td>
      <td>${progressMarkup(reassignment)}</td>
    `;
    bindSelectableRow(row, key === state.selectedReassignmentKey, () => {
      state.selectedReassignmentKey = key;
      renderResourceTable();
    });
    elements.topicsBody.append(row);
  }

  renderReassignmentDetails(
    rows.find((reassignment) => reassignmentKey(reassignment) === state.selectedReassignmentKey) ?? null,
    appendDetail,
  );
}

function renderReassignmentDetails(reassignment: ReassignmentRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!reassignment) {
    appendDetail("State", state.reassignmentsState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Topic", reassignment.topic || "-");
  appendDetail("Partition", String(reassignment.partition));
  appendDetail("Current replicas", replicaList(reassignment.replicas));
  appendDetail("Adding replicas", replicaList(reassignment.adding_replicas));
  appendDetail("Removing replicas", replicaList(reassignment.removing_replicas));
  appendDetail("Estimated progress", reassignment.progress_available ? `~${reassignment.progress_percent}% (${formatBytes(reassignment.copied_bytes)} / ${formatBytes(reassignment.estimated_bytes)})` : "Estimate unavailable");
  appendDetail("Progress updated", reassignment.progress_updated_at ? new Date(reassignment.progress_updated_at).toLocaleString() : "-");
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}

function progressMarkup(reassignment: ReassignmentRow): string {
  if (!reassignment.progress_available) {
    return `<div class="reassignment-progress" title="Kafka log-directory sizes are unavailable"><progress max="100"></progress><span>Estimate unavailable</span></div>`;
  }
  const percent = Math.max(0, Math.min(99, reassignment.progress_percent));
  return `<div class="reassignment-progress" title="${escapeAttribute(`${formatBytes(reassignment.copied_bytes)} / ${formatBytes(reassignment.estimated_bytes)}`)}"><progress max="100" value="${percent}"></progress><span>~${percent}%</span></div>`;
}

function formatBytes(value: number): string {
  if (!Number.isFinite(value) || value < 0) return "-";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let scaled = value;
  let unit = 0;
  while (scaled >= 1024 && unit < units.length - 1) { scaled /= 1024; unit += 1; }
  return `${scaled >= 10 || unit === 0 ? scaled.toFixed(0) : scaled.toFixed(1)} ${units[unit]}`;
}

function replicaList(values: number[] | null | undefined): string {
  return values?.length ? values.join(",") : "-";
}
