import type { KSQLObjectRow } from "../api/types";
import { elements } from "./dom";
import { dispatchKSQLObjectSelect } from "./events";
import { state } from "./state";
import { openKafkaTopic } from "./resource-navigation";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

export function renderKSQLDB(renderTableHeader: (labels: string[], sortableColumns?: ReadonlySet<number>) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.ksqlObjects.filter((object) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(object).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Kind", "Name", "Topic", "Key", "Value", "Status"], new Set([0, 1, 2, 5]));

  if (state.ksqlState === "loading") {
    appendEmptyRow("Loading ksqlDB objects");
    renderKSQLDetails(null, appendDetail);
    return;
  }

  if (state.ksqlState === "error") {
    appendEmptyRow(state.ksqlError);
    renderKSQLDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No ksqlDB objects");
    renderKSQLDetails(null, appendDetail);
    return;
  }

  if (!rows.some((object) => object.name === state.selectedKSQLObjectName)) {
    state.selectedKSQLObjectName = rows[0]?.name ?? null;
  }

  for (const object of rows) {
    const row = document.createElement("tr");
    if (object.name === state.selectedKSQLObjectName) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td>${escapeHTML(object.kind || "-")}</td>
      <td title="${escapeAttribute(object.name)}">${escapeHTML(object.name || "-")}</td>
      <td title="${escapeAttribute(kafkaTopic(object))}"></td>
      <td>${escapeHTML(object.key_format || "-")}</td>
      <td>${escapeHTML(object.value_format || "-")}</td>
      <td>${escapeHTML(object.status || "-")}</td>
    `;
    const topic = kafkaTopic(object);
    if (topic) {
      const link = document.createElement("button");
      link.type = "button"; link.className = "ksql-topic-link"; link.textContent = topic; link.title = `Open Kafka topic ${topic}`;
      link.addEventListener("click", (event) => { event.stopPropagation(); openKafkaTopic(topic); });
      row.cells[2].append(link);
    } else row.cells[2].textContent = "-";
    bindSelectableRow(row, object.name === state.selectedKSQLObjectName, () => {
      state.selectedKSQLObjectName = object.name;
      dispatchKSQLObjectSelect(object.name);
      renderKSQLDB(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderKSQLDetails(rows.find((object) => object.name === state.selectedKSQLObjectName) ?? null, appendDetail);
}

function renderKSQLDetails(object: KSQLObjectRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  appendDetail("Server status", state.ksqlInfo?.server_status || "-");
  appendDetail("Version", state.ksqlInfo?.version || "-");
  appendDetail("Service ID", state.ksqlInfo?.service_id || "-");
  if (!object) {
    appendDetail("State", state.ksqlState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Kind", object.kind || "-");
  appendDetail("Name", object.name || "-");
  appendDetail("Topic", object.topic || "-");
  appendDetail("Key format", object.key_format || "-");
  appendDetail("Value format", object.value_format || "-");
  appendDetail("Partitions", object.partitions || "-");
  appendDetail("Replicas", object.replicas || "-");
  if (state.ksqlDetailState === "loading") {
    appendDetail("Details", "Loading");
    return;
  }
  if (state.ksqlDetailState === "error") {
    appendDetail("Details", state.ksqlDetailError);
    return;
  }
  const detail = state.selectedKSQLDetail;
  if (!detail) {
    appendDetail("Details", "Not loaded");
    return;
  }
  appendDetail("Title", detail.title || "-");
  for (const row of detail.rows.slice(0, 8)) {
    appendDetail(row.name || "Property", row.value || "-");
  }
  if (detail.text) {
    appendDetail("Text", compactText(detail.text));
  }
  const query = state.selectedKSQLQuery;
  if (query) {
    appendDetail("Preview columns", query.columns.join(", ") || "-");
    appendDetail("Preview rows", String(query.rows.length));
    if (query.rows[0]) {
      appendDetail("First row", query.rows[0].join(" | "));
    }
  }
}

function kafkaTopic(object: KSQLObjectRow): string {
  if (object.topic && object.topic !== "-") return object.topic;
  return object.kind.toUpperCase() === "TOPIC" ? object.name : "";
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}

function compactText(value: string): string {
  const normalized = value.trim().replace(/\s+/g, " ");
  if (normalized.length <= 180) {
    return normalized || "-";
  }
  return `${normalized.slice(0, 177)}...`;
}
