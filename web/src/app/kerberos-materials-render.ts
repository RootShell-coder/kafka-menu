import type { KerberosMaterialRow } from "../api/types";
import { elements } from "./dom";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount } from "./utils";

export function renderKerberosMaterials(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.kerberosMaterials.filter((item) => Object.values(item).some((value) => String(value).toLowerCase().includes(state.filter)));
  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  elements.detailsList.replaceChildren();
  renderTableHeader(["ID", "Type", "References", "Updated"]);
  if (state.kerberosMaterialsState !== "ready" || rows.length === 0) {
    const message = state.kerberosMaterialsState === "loading" ? "Loading Kerberos materials" : state.kerberosMaterialsState === "error" ? state.kerberosMaterialsError : "No Kerberos materials";
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`;
    elements.topicsBody.append(row);
    appendDetail("State", message);
    return;
  }
  if (!rows.some((item) => item.id === state.selectedKerberosMaterialID)) state.selectedKerberosMaterialID = rows[0]?.id ?? null;
  for (const item of rows) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${escapeHTML(item.id)}</td><td>${escapeHTML(item.kind)}</td><td>${item.reference_count}</td><td>${escapeHTML(formatTime(item.updated_at))}</td>`;
    bindSelectableRow(row, item.id === state.selectedKerberosMaterialID, () => { state.selectedKerberosMaterialID = item.id; renderKerberosMaterials(renderTableHeader, appendDetail); });
    elements.topicsBody.append(row);
  }
  renderDetails(rows.find((item) => item.id === state.selectedKerberosMaterialID) ?? null, appendDetail);
}

function renderDetails(item: KerberosMaterialRow | null, appendDetail: (label: string, value: string) => void): void {
  if (!item) return;
  appendDetail("ID", item.id);
  appendDetail("Type", item.kind);
  appendDetail("References", String(item.reference_count));
  appendDetail("Created", formatTime(item.created_at));
  appendDetail("Updated", formatTime(item.updated_at));
}

function formatTime(value?: string): string { return value ? new Date(value).toLocaleString() : "-"; }
