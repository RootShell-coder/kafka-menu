import type { SettingRow } from "../api/types";
import { elements } from "./dom";
import { settingKey } from "./settings";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

interface FlatSettingRow extends SettingRow {
  section: string;
}

export function renderSettings(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = settingsRows().filter((row) => {
    if (!state.filter) {
      return true;
    }
    return [row.section, row.key, row.value, row.detail].some((value) => value.toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Section", "Setting", "Value", "Detail"]);

  if (state.settingsState === "loading") {
    appendEmptyRow("Loading settings");
    renderSettingDetails(null, appendDetail);
    return;
  }

  if (state.settingsState === "error") {
    appendEmptyRow(state.settingsError);
    renderSettingDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No settings");
    renderSettingDetails(null, appendDetail);
    return;
  }

  if (!rows.some((row) => settingKey(row.section, row.key) === state.selectedSettingKey)) {
    state.selectedSettingKey = settingKey(rows[0].section, rows[0].key);
  }

  for (const setting of rows) {
    const key = settingKey(setting.section, setting.key);
    const row = document.createElement("tr");
    if (key === state.selectedSettingKey) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td>${escapeHTML(setting.section)}</td>
      <td title="${escapeAttribute(setting.key)}">${escapeHTML(setting.key)}</td>
      <td>${escapeHTML(setting.value || "-")}</td>
      <td title="${escapeAttribute(setting.detail)}">${escapeHTML(setting.detail || "-")}</td>
    `;
    bindSelectableRow(row, key === state.selectedSettingKey, () => {
      state.selectedSettingKey = key;
      renderSettings(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderSettingDetails(rows.find((row) => settingKey(row.section, row.key) === state.selectedSettingKey) ?? null, appendDetail);
}

function settingsRows(): FlatSettingRow[] {
  const rows: FlatSettingRow[] = [];
  for (const section of state.settingsSections) {
    for (const row of section.rows) {
      rows.push({ ...row, section: section.name });
    }
  }
  return rows;
}

function renderSettingDetails(setting: FlatSettingRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  if (!setting) {
    appendDetail("State", state.settingsState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Section", setting.section);
  appendDetail("Setting", setting.key);
  appendDetail("Value", setting.value || "-");
  appendDetail("Detail", setting.detail || "-");
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}
