import type { QuotaRow } from "../api/types";
import { elements } from "./dom";
import { quotaKey } from "./quotas";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

export function renderQuotas(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.quotas.filter((quota) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(quota).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Entity", "Config", "Value"]);

  if (state.quotasState === "loading") {
    appendEmptyRow("Loading quotas");
    renderQuotaDetails(null, appendDetail);
    return;
  }

  if (state.quotasState === "error") {
    appendEmptyRow(state.quotasError);
    renderQuotaDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No quotas");
    renderQuotaDetails(null, appendDetail);
    return;
  }

  if (!rows.some((quota) => quotaKey(quota) === state.selectedQuotaKey)) {
    state.selectedQuotaKey = rows[0] ? quotaKey(rows[0]) : null;
  }

  for (const quota of rows) {
    const key = quotaKey(quota);
    const row = document.createElement("tr");
    if (key === state.selectedQuotaKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(quota.entity)}">${escapeHTML(quota.entity || "-")}</td>
      <td>${escapeHTML(quota.config_key || "-")}</td>
      <td>${formatQuotaValue(quota.value)}</td>
    `;
    bindSelectableRow(row, key === state.selectedQuotaKey, () => {
      state.selectedQuotaKey = key;
      renderQuotas(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderQuotaDetails(rows.find((quota) => quotaKey(quota) === state.selectedQuotaKey) ?? null, appendDetail);
}

function renderQuotaDetails(quota: QuotaRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!quota) {
    appendDetail("State", state.quotasState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Entity", quota.entity || "-");
  appendDetail("Config key", quota.config_key || "-");
  appendDetail("Value", formatQuotaValue(quota.value));
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="3" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}

function formatQuotaValue(value: number): string {
  if (!Number.isFinite(value)) {
    return "-";
  }
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: 3 }).format(value);
}
