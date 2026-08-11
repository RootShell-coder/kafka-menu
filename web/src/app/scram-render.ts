import type { SCRAMRow } from "../api/types";
import { elements } from "./dom";
import { scramKey } from "./scram";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

export function renderSCRAM(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.scramCredentials.filter((credential) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(credential).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["User", "Mechanism", "Iterations", "Status"]);

  if (state.scramState === "loading") {
    appendEmptyRow("Loading SCRAM credentials");
    renderSCRAMDetails(null, appendDetail);
    return;
  }

  if (state.scramState === "error") {
    appendEmptyRow(state.scramError);
    renderSCRAMDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No SCRAM credentials");
    renderSCRAMDetails(null, appendDetail);
    return;
  }

  if (!rows.some((credential) => scramKey(credential) === state.selectedSCRAMKey)) {
    state.selectedSCRAMKey = rows[0] ? scramKey(rows[0]) : null;
  }

  for (const credential of rows) {
    const key = scramKey(credential);
    const row = document.createElement("tr");
    if (key === state.selectedSCRAMKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(credential.user)}">${escapeHTML(credential.user || "-")}</td>
      <td>${escapeHTML(credential.mechanism || "-")}</td>
      <td>${credential.iterations || "-"}</td>
      <td>${escapeHTML(credential.error_message || "ok")}</td>
    `;
    bindSelectableRow(row, key === state.selectedSCRAMKey, () => {
      state.selectedSCRAMKey = key;
      renderSCRAM(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderSCRAMDetails(rows.find((credential) => scramKey(credential) === state.selectedSCRAMKey) ?? null, appendDetail);
}

function renderSCRAMDetails(credential: SCRAMRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!credential) {
    appendDetail("State", state.scramState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("User", credential.user || "-");
  appendDetail("Mechanism", credential.mechanism || "-");
  appendDetail("Iterations", credential.iterations ? String(credential.iterations) : "-");
  appendDetail("Status", credential.error_message || "ok");
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}
