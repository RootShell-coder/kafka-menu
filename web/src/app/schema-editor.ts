import { loadSchema, loadSchemaVersions, previewSchemaVersion, registerSchemaVersion } from "../api/client";
import type { SchemaPreviewResponse, SchemaVersionMutationInput } from "../api/types";
import { createSchemaEditorDialog, type SchemaEditorElements } from "./schema-editor-dialog";
import { createSchemaAdvancedEditor, type SchemaAdvancedEditor } from "./schema-editor-advanced";
import { formatSchemaSource, renderSchemaHighlight } from "./schema-editor-highlight";
import { unifiedSchemaDiff } from "./schema-format";
import { addSchemaReference, collectSchemaReferences, ensureSchemaSubjectOptions } from "./schema-editor-references";
import { elements } from "./dom";
import { dispatchSchemaRegistryChanged } from "./events";
import { refreshSchemaRegistry } from "./schema-registry";
import { state } from "./state";

export type SchemaEditorMode = "new" | "version" | "clone";

export function openSchemaEditor(mode: SchemaEditorMode): void {
  const editor = createSchemaEditorDialog();
  const selected = state.selectedSchema;
  editor.title.textContent = mode === "version" ? "Register new version" : mode === "clone" ? "Clone schema to subject" : "Register schema";
  editor.submit.textContent = mode === "version" ? "Register version" : mode === "clone" ? "Clone schema" : "Register schema";
  editor.subject.value = mode === "version" ? state.selectedSchemaSubject ?? "" : "";
  editor.subject.readOnly = mode === "version";
  editor.type.value = selected?.schema_type === "PROTOBUF" ? "PROTOBUF" : selected?.schema_type === "JSON" || selected?.schema_type === "JSONSCHEMA" ? "JSON" : "AVRO";
  editor.source.value = mode === "new" ? templateFor(editor.type.value) : selected?.schema ?? templateFor(editor.type.value);
  for (const reference of mode === "new" ? [] : selected?.references ?? []) addSchemaReference(editor, reference);
  ensureSchemaSubjectOptions();
  const advanced = createSchemaAdvancedEditor(editor.advanced, {
    metadata: state.schemaMetadataAdvertised, ruleSet: state.schemaRuleSetAdvertised, normalize: state.schemaNormalizeAdvertised,
  }, mode === "new" ? {} : { metadata: selected?.metadata, rule_set: selected?.rule_set });
  bindEditor(editor, advanced);
  updateEditor(editor);
  editor.dialog.showModal();
}

function bindEditor(editor: SchemaEditorElements, advanced: SchemaAdvancedEditor): void {
  let preview: SchemaPreviewResponse | null = null;
  const invalidate = (event?: Event) => {
    if ((event?.target as HTMLElement | null)?.getAttribute("name") === "confirmation") return;
    preview = null; editor.submit.disabled = true;
    editor.diagnostics.className = "schema-diagnostics";
    editor.diagnostics.textContent = "Schema changed. Preview syntax and compatibility again.";
  };
  editor.form.addEventListener("input", (event) => { invalidate(event); updateEditor(editor); updateSubmit(editor, preview); });
  advanced.onChange(() => { invalidate(); updateSubmit(editor, preview); });
  editor.type.addEventListener("change", () => { if (!editor.source.value.trim()) editor.source.value = templateFor(editor.type.value); invalidate(); updateEditor(editor); });
  editor.source.addEventListener("scroll", () => syncScroll(editor));
  editor.source.addEventListener("keyup", () => updatePosition(editor));
  editor.source.addEventListener("click", () => updatePosition(editor));
  editor.addReference.addEventListener("click", () => { addSchemaReference(editor); invalidate(); });
  editor.format.addEventListener("click", () => {
    try { editor.source.value = formatSchemaSource(editor.source.value, editor.type.value); invalidate(); updateEditor(editor); }
    catch (error) { showEditorError(editor, error); }
  });
  editor.preview.addEventListener("click", async () => {
    setBusy(editor, true);
    try {
      preview = await previewSchemaVersion(editor.subject.value.trim(), requestFrom(editor, advanced));
      renderPreview(editor, preview);
    } catch (error) { preview = null; showEditorError(editor, error); }
    finally { setBusy(editor, false); updateSubmit(editor, preview); }
  });
  editor.confirmation.addEventListener("input", () => updateSubmit(editor, preview));
  editor.form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!preview?.preview_token || editor.confirmation.value !== confirmation(editor)) return;
    setBusy(editor, true);
    try {
      const subject = editor.subject.value.trim();
      await registerSchemaVersion(subject, { ...requestFrom(editor, advanced), preview_token: preview.preview_token, confirmation: editor.confirmation.value });
      editor.dialog.close();
      await refreshRegisteredSubject(subject);
      dispatchSchemaRegistryChanged();
    } catch (error) {
      if (error instanceof Error && error.message.includes("schema subject changed after preview")) {
        const latest = await loadLatestSchemaSource(editor.subject.value.trim()).catch(() => "");
        showEditorConflict(editor, error, latest);
      }
      else showEditorError(editor, error);
      preview = null; setBusy(editor, false); updateSubmit(editor, preview);
    }
  });
  editor.cancel.addEventListener("click", () => editor.dialog.close());
  editor.dialog.addEventListener("close", () => editor.dialog.remove());
}

function requestFrom(editor: SchemaEditorElements, advanced: SchemaAdvancedEditor): SchemaVersionMutationInput {
  return { schema_type: editor.type.value, schema: editor.source.value, references: collectSchemaReferences(editor), ...advanced.collect() };
}

function renderPreview(editor: SchemaEditorElements, preview: SchemaPreviewResponse): void {
  const lines = [...(preview.diagnostics ?? []).map((item) => `${item.severity.toUpperCase()}: ${item.message}`), ...(preview.compatibility_messages ?? [])];
  if (preview.valid && (!preview.existing_subject || preview.compatible)) {
    editor.diagnostics.className = "schema-diagnostics success";
    lines.unshift(preview.existing_subject ? "Schema is valid and compatible." : "Schema is valid. This is a new subject.");
  } else {
    editor.diagnostics.className = "schema-diagnostics error";
    if (preview.valid) lines.unshift("Schema is valid but incompatible with the current subject policy.");
  }
  editor.diagnostics.textContent = lines.join("\n") || "Preview completed.";
  editor.confirmationLabel.textContent = `Type exactly: ${confirmation(editor)}`;
}

function updateEditor(editor: SchemaEditorElements): void {
  renderSchemaHighlight(editor.highlight, editor.source.value, editor.type.value);
  editor.lines.textContent = Array.from({ length: Math.max(1, editor.source.value.split("\n").length) }, (_, index) => String(index + 1)).join("\n");
  updatePosition(editor); syncScroll(editor);
}

function syncScroll(editor: SchemaEditorElements): void {
  editor.highlight.scrollTop = editor.source.scrollTop; editor.highlight.scrollLeft = editor.source.scrollLeft; editor.lines.scrollTop = editor.source.scrollTop;
}

function updatePosition(editor: SchemaEditorElements): void {
  const before = editor.source.value.slice(0, editor.source.selectionStart);
  const lines = before.split("\n");
  editor.dialog.querySelector<HTMLElement>("[data-position]")!.textContent = `Line ${lines.length}, column ${(lines.at(-1)?.length ?? 0) + 1}`;
}

function updateSubmit(editor: SchemaEditorElements, preview: SchemaPreviewResponse | null): void {
  editor.submit.disabled = !preview?.preview_token || editor.confirmation.value !== confirmation(editor);
}

function confirmation(editor: SchemaEditorElements): string { return `REGISTER ${editor.subject.value.trim()}`; }
function setBusy(editor: SchemaEditorElements, busy: boolean): void { editor.preview.disabled = busy; editor.submit.disabled = busy || editor.submit.disabled; editor.form.setAttribute("aria-busy", String(busy)); }
function showEditorError(editor: SchemaEditorElements, error: unknown): void { editor.diagnostics.className = "schema-diagnostics error"; editor.diagnostics.textContent = error instanceof Error ? error.message : String(error); }

function showEditorConflict(editor: SchemaEditorElements, error: Error, latest: string): void {
  editor.diagnostics.className = "schema-diagnostics error";
  editor.diagnostics.textContent = latest ? `${error.message}\n\nLatest version vs your draft:\n${unifiedSchemaDiff(latest, editor.source.value)}` : error.message;
}

async function loadLatestSchemaSource(subject: string): Promise<string> {
  const versions = await loadSchemaVersions(subject);
  const latest = Math.max(...(versions.versions ?? []));
  if (!Number.isFinite(latest)) return "";
  const response = await loadSchema(subject, latest);
  return response.schema?.schema ?? "";
}

async function refreshRegisteredSubject(subject: string): Promise<void> {
  state.filter = subject.toLowerCase(); elements.topicFilter.value = subject;
  for (const delay of [0, 250, 750]) {
    if (delay) await new Promise((resolve) => setTimeout(resolve, delay));
    await refreshSchemaRegistry();
    if (state.schemaSubjects.some((item) => item.name === subject)) return;
  }
}

function templateFor(type: string): string {
  if (type === "PROTOBUF") return 'syntax = "proto3";\n\nmessage Record {\n  string id = 1;\n}\n';
  if (type === "JSON") return '{\n  "type": "object",\n  "properties": {\n    "id": { "type": "string" }\n  }\n}\n';
  return '{\n  "type": "record",\n  "name": "Record",\n  "fields": [\n    { "name": "id", "type": "string" }\n  ]\n}\n';
}
