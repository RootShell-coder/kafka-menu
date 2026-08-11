import type { SchemaReferenceRow, SchemaSubjectRow, SchemaVersionRow } from "../api/types";
import { canonicalSchema, rawSchema, unifiedSchemaDiff } from "./schema-format";
import { appendFormattedJSON, appendJSONSyntax } from "./json-syntax";
import { bindSchemaWorkspaceControls } from "./schema-workspace-bindings";
import { schemaWorkspace } from "./schema-workspace-state";
import { state } from "./state";

export function schemaWorkspaceRow(subject: SchemaSubjectRow): HTMLTableRowElement {
  const row = document.createElement("tr");
  row.className = "schema-workspace-row";
  const cell = document.createElement("td");
  cell.colSpan = 6;
  const root = document.createElement("section");
  root.className = "schema-workspace";
  root.setAttribute("aria-label", `Schema workspace for ${subject.name}`);
  root.append(workspaceToolbar(), schemaContent(), referenceSection(state.selectedSchema?.references ?? []), referencedBySection(), lookupSection());
  bindSchemaWorkspaceControls(root);
  cell.append(root);
  row.append(cell);
  return row;
}

function workspaceToolbar(): HTMLElement {
  const toolbar = document.createElement("div");
  toolbar.className = "schema-workspace-toolbar";
  toolbar.append(labeledSelect("Version history", "schema-version", versionOptions(false)), labeledSelect("Compare with", "schema-compare", versionOptions(true)));
  const modes = document.createElement("div");
  modes.className = "schema-view-modes";
  modes.setAttribute("aria-label", "Schema representation");
  for (const mode of ["raw", "canonical", "side-by-side", "diff"] as const) {
    const button = document.createElement("button");
    button.type = "button"; button.dataset.schemaView = mode;
    button.textContent = mode === "raw" ? "Raw" : mode === "canonical" ? "Canonical" : mode === "side-by-side" ? "Side by side" : "Unified diff";
    button.classList.toggle("active", schemaWorkspace.viewMode === mode);
    button.setAttribute("aria-pressed", String(schemaWorkspace.viewMode === mode));
    if ((mode === "diff" || mode === "side-by-side") && schemaWorkspace.compareVersion === null) button.disabled = true;
    modes.append(button);
  }
  toolbar.append(modes, idLookupForm());
  return toolbar;
}

function labeledSelect(labelText: string, kind: string, options: HTMLOptionElement[]): HTMLLabelElement {
  const label = document.createElement("label");
  const caption = document.createElement("span"); caption.textContent = labelText;
  const select = document.createElement("select"); select.dataset[kind === "schema-version" ? "schemaVersion" : "schemaCompare"] = "";
  select.append(...options);
  label.append(caption, select);
  return label;
}

function versionOptions(compare: boolean): HTMLOptionElement[] {
  const options: HTMLOptionElement[] = [];
  if (compare) options.push(new Option("No comparison", "", schemaWorkspace.compareVersion === null, schemaWorkspace.compareVersion === null));
  for (const version of [...state.schemaVersions].sort((a, b) => b - a)) {
    if (compare && version === state.selectedSchemaVersion) continue;
    const selected = compare ? version === schemaWorkspace.compareVersion : version === state.selectedSchemaVersion;
    options.push(new Option(`Version ${version}`, String(version), selected, selected));
  }
  return options;
}

function idLookupForm(): HTMLFormElement {
  const form = document.createElement("form"); form.className = "schema-id-lookup"; form.dataset.schemaIdForm = "";
  const label = document.createElement("label"); const caption = document.createElement("span"); caption.textContent = "Global schema ID";
  const input = document.createElement("input"); input.type = "number"; input.min = "0"; input.step = "1"; input.placeholder = "ID"; input.value = schemaWorkspace.lookupID; input.dataset.schemaId = "";
  label.append(caption, input);
  const button = document.createElement("button"); button.type = "submit"; button.textContent = "Find";
  form.append(label, button); return form;
}

function schemaContent(): HTMLElement {
  const content = document.createElement("div"); content.className = "schema-source";
  const heading = document.createElement("strong");
  heading.textContent = state.selectedSchemaVersion === null ? "Schema" : `Version ${state.selectedSchemaVersion} · ID ${state.selectedSchema?.id ?? "-"}`;
  content.append(heading);
  if (schemaWorkspace.viewMode === "side-by-side" && state.selectedSchema && schemaWorkspace.compareSchema) {
    content.append(sideBySideSchemas());
    return content;
  }
  const pre = document.createElement("pre");
  if (state.schemaDetailState === "loading") pre.textContent = "Loading schema version…";
  else if (state.schemaDetailState === "error") pre.textContent = state.schemaDetailError;
  else if (!state.selectedSchema) pre.textContent = "Select a schema version";
  else if (schemaWorkspace.viewMode === "raw") pre.textContent = rawSchema(state.selectedSchema.schema);
  else if (schemaWorkspace.viewMode === "diff") {
    if (schemaWorkspace.compareSchema) appendJSONSyntax(pre, unifiedSchemaDiff(schemaWorkspace.compareSchema.schema, state.selectedSchema.schema));
    else pre.textContent = "Select a comparison version";
  }
  else if (schemaWorkspace.viewMode === "side-by-side") pre.textContent = "Select a comparison version";
  else appendFormattedJSON(pre, canonicalSchema(state.selectedSchema.schema));
  content.append(pre); return content;
}

function sideBySideSchemas(): HTMLElement {
  const columns = document.createElement("div");
  columns.className = "schema-side-by-side";
  for (const item of [
    { label: `Version ${schemaWorkspace.compareVersion}`, schema: schemaWorkspace.compareSchema?.schema ?? "" },
    { label: `Version ${state.selectedSchemaVersion}`, schema: state.selectedSchema?.schema ?? "" },
  ]) {
    const column = document.createElement("section");
    const label = document.createElement("strong"); label.textContent = item.label;
    const pre = document.createElement("pre"); appendFormattedJSON(pre, canonicalSchema(item.schema));
    column.append(label, pre); columns.append(column);
  }
  return columns;
}

function referenceSection(references: SchemaReferenceRow[]): HTMLElement {
  const section = document.createElement("div"); section.className = "schema-links";
  const heading = document.createElement("strong"); heading.textContent = "Referenced schemas"; section.append(heading);
  if (references.length === 0) { const empty = document.createElement("span"); empty.textContent = "None"; section.append(empty); return section; }
  for (const reference of references) section.append(schemaLink(reference.name, { subject: reference.subject, version: reference.version }));
  return section;
}

function referencedBySection(): HTMLElement {
  const section = document.createElement("div"); section.className = "schema-links";
  const heading = document.createElement("strong"); heading.textContent = "Referenced by"; section.append(heading);
  if (schemaWorkspace.referencedByState === "loading") { section.append("Loading…"); return section; }
  if (schemaWorkspace.referencedByState === "error") { section.classList.add("error"); section.append(schemaWorkspace.referencedByError); return section; }
  if (schemaWorkspace.referencedBy.length === 0) { section.append("None"); return section; }
  for (const version of schemaWorkspace.referencedBy) section.append(schemaLink(`${version.subject} v${version.version}`, version));
  return section;
}

function lookupSection(): HTMLElement {
  const section = document.createElement("div"); section.className = "schema-id-result";
  if (schemaWorkspace.lookupState === "idle") return section;
  if (schemaWorkspace.lookupState === "loading") { section.textContent = "Looking up global schema ID…"; return section; }
  if (schemaWorkspace.lookupState === "error") { section.classList.add("error"); section.textContent = schemaWorkspace.lookupError; return section; }
  const result = schemaWorkspace.lookupResult;
  if (!result) return section;
  const heading = document.createElement("strong"); heading.textContent = `ID ${result.schema.id} · ${result.schema.schema_type || "AVRO"}`; section.append(heading);
  const bindings = document.createElement("div"); bindings.className = "schema-links";
  if ((result.versions ?? []).length === 0) bindings.textContent = "No subject bindings";
  for (const version of result.versions ?? []) bindings.append(schemaLink(`${version.subject} v${version.version}`, version));
  section.append(bindings); return section;
}

function schemaLink(text: string, target: SchemaVersionRow): HTMLButtonElement {
  const button = document.createElement("button"); button.type = "button"; button.textContent = text;
  button.dataset.schemaSubject = target.subject; button.dataset.schemaVersion = String(target.version);
  return button;
}
