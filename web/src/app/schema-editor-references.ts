import type { SchemaMutationReference } from "../api/types";
import type { SchemaEditorElements } from "./schema-editor-dialog";
import { state } from "./state";

export function addSchemaReference(editor: SchemaEditorElements, value?: Partial<SchemaMutationReference>): void {
  const row = document.createElement("div"); row.className = "schema-reference-row";
  const name = input("Reference name / import", value?.name ?? ""); name.dataset.referenceName = "";
  const subject = input("Subject", value?.subject ?? ""); subject.dataset.referenceSubject = ""; subject.setAttribute("list", "schema-subject-options");
  const version = input("Version", value?.version ? String(value.version) : ""); version.type = "number"; version.min = "1"; version.step = "1"; version.dataset.referenceVersion = "";
  const remove = document.createElement("button"); remove.type = "button"; remove.textContent = "Remove"; remove.className = "danger"; remove.addEventListener("click", () => { row.remove(); editor.references.dispatchEvent(new Event("input", { bubbles: true })); });
  row.append(name, subject, version, remove); editor.references.append(row);
}

export function collectSchemaReferences(editor: SchemaEditorElements): SchemaMutationReference[] {
  return [...editor.references.querySelectorAll<HTMLElement>(".schema-reference-row")].map((row) => ({
    name: row.querySelector<HTMLInputElement>("[data-reference-name]")?.value.trim() ?? "",
    subject: row.querySelector<HTMLInputElement>("[data-reference-subject]")?.value.trim() ?? "",
    version: Number(row.querySelector<HTMLInputElement>("[data-reference-version]")?.value),
  })).filter((item) => item.name || item.subject || item.version);
}

export function ensureSchemaSubjectOptions(): void {
  let list = document.querySelector<HTMLDataListElement>("#schema-subject-options");
  if (!list) { list = document.createElement("datalist"); list.id = "schema-subject-options"; document.body.append(list); }
  list.replaceChildren(...state.schemaSubjects.map((subject) => new Option(subject.name)));
}

function input(placeholder: string, value: string): HTMLInputElement {
  const element = document.createElement("input"); element.placeholder = placeholder; element.value = value; element.autocomplete = "off"; return element;
}
