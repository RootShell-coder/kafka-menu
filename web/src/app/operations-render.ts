import type { DurableOperationRow } from "../api/types";
import { elements } from "./dom";
import { state } from "./state";
import { appendJSONDetail } from "./json-syntax";
import { bindSelectableRow, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderOperations(renderHeader: (labels: string[], sortableColumns?: ReadonlySet<number>) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.operations.filter((item) => !state.filter || Object.values(item).some((value) => String(value).toLowerCase().includes(state.filter)));
  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderHeader(["Updated", "Operation", "Cluster", "Status", "ID"], new Set([0]));
  if (state.operationsState === "loading") return empty("Loading operations", appendDetail);
  if (state.operationsState === "error") return empty(state.operationsError, appendDetail);
  if (rows.length === 0) return empty("No durable operations", appendDetail);
  if (!rows.some((item) => item.id === state.selectedOperationID)) state.selectedOperationID = rows[0]?.id ?? null;
  for (const item of rows) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${escapeHTML(formatTime(item.updated_at))}</td><td>${escapeHTML(item.operation)}</td><td>${escapeHTML(item.cluster_name || item.cluster_id)}</td><td>${operationStatus(item.status)}</td><td>${escapeHTML(item.id)}</td>`;
    bindSelectableRow(row, item.id === state.selectedOperationID, () => { state.selectedOperationID = item.id; renderOperations(renderHeader, appendDetail); });
    elements.topicsBody.append(row);
  }
  renderDetails(rows.find((item) => item.id === state.selectedOperationID) ?? null, appendDetail);
}

function renderDetails(item: DurableOperationRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!item) { appendDetail("State", "No selected row"); return; }
  appendDetail("Operation ID", item.id);
  appendDetail("Operation", item.operation);
  appendDetail("Status", item.status);
  appendDetail("Cluster", item.cluster_name || item.cluster_id);
  appendDetail("Principal", `${item.principal_source}:${item.principal_id}`);
  appendDetail("Created", formatTime(item.created_at));
  appendDetail("Updated", formatTime(item.updated_at));
  appendJSONDetail(elements.detailsList, "Target", item.target_json);
  const result = parseOperationResult(item.result_json);
  if (result) {
    appendDetail("Outcome", summarizeTargets(result.targets));
    for (const [index, target] of result.targets.slice(0, 20).entries()) {
      appendDetail(`Target ${index + 1}`, `${targetLabel(target)}: ${target.status}${target.error_code ? ` (${target.error_code})` : ""}`);
    }
    if (result.targets.length > 20) appendDetail("Additional targets", String(result.targets.length - 20));
  }
  appendJSONDetail(elements.detailsList, "Result", item.result_json);
  if (item.error_message) appendDetail("Error", item.error_message);
}

function empty(message: string, appendDetail: (label: string, value: string) => void): void { const row = document.createElement("tr"); row.innerHTML = `<td colspan="5" class="empty-cell">${escapeHTML(message)}</td>`; elements.topicsBody.append(row); elements.detailsList.replaceChildren(); appendDetail("State", message); }
function formatTime(value: string): string { const date = new Date(value); return Number.isNaN(date.valueOf()) ? value : date.toLocaleString(); }
function operationStatus(status: string): string {
  const label = status.replaceAll("_", " ");
  if (["succeeded", "reconciled"].includes(status)) return statusBadge(label, "success");
  if (["partial", "outcome_unknown"].includes(status)) return statusBadge(label, "warning");
  if (status === "failed") return statusBadge(label, "danger");
  return statusBadge(label, "neutral");
}

interface OperationResultTarget {
  type?: string;
  name?: string;
  topic?: string;
  partition?: number;
  status: string;
  error_code?: string;
}

function parseOperationResult(raw: string): { targets: OperationResultTarget[] } | null {
  try {
    const value = JSON.parse(raw) as { targets?: unknown };
    if (!Array.isArray(value.targets)) return null;
    const targets = value.targets.filter((item): item is OperationResultTarget => {
      if (!item || typeof item !== "object") return false;
      return typeof (item as { status?: unknown }).status === "string";
    });
    return { targets };
  } catch {
    return null;
  }
}

function summarizeTargets(targets: OperationResultTarget[]): string {
  if (targets.length === 0) return "No target results";
  const counts = new Map<string, number>();
  for (const target of targets) counts.set(target.status, (counts.get(target.status) ?? 0) + 1);
  return [...counts.entries()].map(([status, count]) => `${count} ${status.replaceAll("_", " ")}`).join(", ");
}

function targetLabel(target: OperationResultTarget): string {
  const resource = target.topic || target.name || target.type || "target";
  return target.partition === undefined ? resource : `${resource}:${target.partition}`;
}
