import type { CertificateMaterialRow } from "../api/types";
import { elements } from "./dom";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount } from "./utils";

export function renderCertificates(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.certificateMaterials.filter((item) => Object.values(item).some((value) => String(value).toLowerCase().includes(state.filter)));
  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  elements.detailsList.replaceChildren();
  renderTableHeader(["ID", "Type", "References", "Updated"]);
  if (state.certificatesState === "loading" || state.certificatesState === "error" || rows.length === 0) {
    const message = state.certificatesState === "loading" ? "Loading certificates" : state.certificatesState === "error" ? state.certificatesError : "No certificates";
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`;
    elements.topicsBody.append(row);
    appendDetail("State", message);
    return;
  }
  if (!rows.some((item) => item.id === state.selectedCertificateID)) state.selectedCertificateID = rows[0]?.id ?? null;
  for (const item of rows) {
    const row = document.createElement("tr");
    if (item.id === state.selectedCertificateID) row.className = "selected";
    row.innerHTML = `<td>${escapeHTML(item.id)}</td><td>${escapeHTML(item.kind)}</td><td>${item.reference_count}</td><td>${escapeHTML(formatTime(item.updated_at))}</td>`;
    bindSelectableRow(row, item.id === state.selectedCertificateID, () => { state.selectedCertificateID = item.id; renderCertificates(renderTableHeader, appendDetail); });
    elements.topicsBody.append(row);
  }
  renderCertificateDetails(rows.find((item) => item.id === state.selectedCertificateID) ?? null, appendDetail);
}

function renderCertificateDetails(item: CertificateMaterialRow | null, appendDetail: (label: string, value: string) => void): void {
  if (!item) return;
  appendDetail("ID", item.id);
  appendDetail("Type", item.kind);
  appendDetail("References", String(item.reference_count));
  appendDetail("Created", formatTime(item.created_at));
  appendDetail("Updated", formatTime(item.updated_at));
}

function formatTime(value: string | undefined): string { return value ? new Date(value).toLocaleString() : "-"; }
