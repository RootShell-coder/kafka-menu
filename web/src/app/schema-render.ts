import type { SchemaSubjectRow } from "../api/types";
import { elements } from "./dom";
import { dispatchSchemaSubjectSelect } from "./events";
import { state } from "./state";
import { schemaWorkspaceRow } from "./schema-workspace-render";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount } from "./utils";

type TableHeaderRenderer = (labels: string[], sortableColumns?: ReadonlySet<number>) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderSchemaRegistry(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
  const rows = state.schemaSubjects.filter((subject) => {
    if (!state.filter) {
      return true;
    }
    return subject.name.toLowerCase().includes(state.filter);
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Subject", "Type", "Latest", "Versions", "Compatibility", "References"], new Set([0]));

  if (state.schemaState === "loading") {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">Loading schema subjects</td>`;
    elements.topicsBody.append(row);
    renderSchemaDetails(null, appendDetail);
    return;
  }

  if (state.schemaState === "error") {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(state.schemaError)}</td>`;
    elements.topicsBody.append(row);
    renderSchemaDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">No schema subjects</td>`;
    elements.topicsBody.append(row);
    renderSchemaDetails(null, appendDetail);
    return;
  }

  if (!rows.some((subject) => subject.name === state.selectedSchemaSubject)) {
    state.selectedSchemaSubject = rows[0]?.name ?? null;
  }

  for (const subject of rows) {
    const selected = subject.name === state.selectedSchemaSubject;
    const row = document.createElement("tr");
    if (selected) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(subject.name)}">${escapeHTML(subject.name)}</td>
      <td>${escapeHTML(subject.schema_type || "-")}</td>
      <td>${subject.latest_version ? `v${subject.latest_version} · ID ${subject.latest_id ?? "-"}` : "-"}</td>
      <td>${subject.schema_type || subject.compatibility ? subject.version_count : "-"}</td>
      <td>${escapeHTML(subject.compatibility || "-")}</td>
      <td>${subject.schema_type ? subject.reference_count : "-"}</td>
    `;
    bindSelectableRow(row, subject.name === state.selectedSchemaSubject, () => {
      state.selectedSchemaSubject = subject.name;
      dispatchSchemaSubjectSelect(subject.name);
      renderSchemaRegistry(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
    if (selected) elements.topicsBody.append(schemaWorkspaceRow(subject));
  }

  renderSchemaDetails(rows.find((subject) => subject.name === state.selectedSchemaSubject) ?? null, appendDetail);
}
function renderSchemaDetails(subject: SchemaSubjectRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  appendDetail("Endpoint", state.schemaEndpointStatus);
  appendDetail("Global compatibility", state.schemaGlobalCompatibility || "-");
  appendDetail("Schema types", state.schemaCapabilityTypes.join(", ") || "Not advertised");
  appendDetail("Metadata", state.schemaMetadataAdvertised ? "Supported" : state.schemaCapabilityError || "Not advertised by endpoint");
  appendDetail("Rule sets", state.schemaRuleSetAdvertised ? "Supported" : state.schemaCapabilityError || "Not advertised by endpoint");
  appendDetail("Normalization", state.schemaNormalizeAdvertised ? "Supported" : state.schemaCapabilityError || "Not advertised by endpoint");
  appendDetail("Restore", state.schemaRestoreSupported ? "Supported" : state.schemaRestoreExplanation || "Not advertised by endpoint");
  if (!subject) {
    appendDetail("State", state.schemaState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("Subject", subject.name);
  appendDetail("Schema type", subject.schema_type || "-");
  appendDetail("Latest version", subject.latest_version ? String(subject.latest_version) : "-");
  appendDetail("Latest ID", subject.latest_id ? String(subject.latest_id) : "-");
  appendDetail("Subject compatibility", `${subject.compatibility || state.schemaSubjectCompatibility || "-"}${state.schemaSubjectCompatibilityInherited ? " (inherited from global)" : " (subject override)"}`);
  appendDetail("Versions", String(subject.version_count || state.schemaVersions.length || "-"));
  appendDetail("References", String(subject.reference_count || 0));
  if (subject.error_message) appendDetail("Summary warning", subject.error_message);
  if (state.schemaDetailState === "loading") {
    appendDetail("Details", "Loading");
    return;
  }
  if (state.schemaDetailState === "error") {
    appendDetail("Details", state.schemaDetailError);
    return;
  }
  const schema = state.selectedSchema;
  if (!schema || schema.subject !== subject.name) {
    appendDetail("Details", "Not loaded");
    return;
  }
  appendDetail("Latest version", String(schema.version));
  appendDetail("Schema ID", String(schema.id));
  appendDetail("Schema type", schema.schema_type || "-");
  for (const reference of schema.references ?? []) appendDetail(`Reference ${reference.name}`, `${reference.subject} v${reference.version}`);
  appendDetail("Schema", schemaPreview(schema.schema));
}
function schemaPreview(value: string): string {
  const normalized = value.trim().replace(/\s+/g, " ");
  if (normalized.length <= 160) {
    return normalized || "-";
  }
  return `${normalized.slice(0, 157)}...`;
}
