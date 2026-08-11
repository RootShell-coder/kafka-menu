import {
  deleteSchemaSubject,
  deleteSchemaVersion,
  inheritSchemaGlobalCompatibility,
  updateSchemaGlobalCompatibility,
  updateSchemaSubjectCompatibility,
} from "../api/client";
import { refreshSchemaRegistry } from "./schema-registry";
import { dispatchSchemaRegistryChanged } from "./events";
import { state } from "./state";

const compatibilityLevels = ["BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE", "FULL", "FULL_TRANSITIVE", "NONE"];

export function openSchemaCompatibilityDialog(scope: "global" | "subject"): void {
  const subject = scope === "subject" ? state.selectedSchemaSubject : null;
  if (scope === "subject" && !subject) return;
  const current = scope === "global" ? state.schemaGlobalCompatibility : state.schemaSubjectCompatibility;
  const target = scope === "global" ? "GLOBAL" : subject!;
  const ui = createDialog(`Set ${scope} compatibility`, "Preview the effective policy change before applying it.");
  const levels = scope === "subject" ? ["INHERIT_GLOBAL", ...compatibilityLevels] : compatibilityLevels;
  const selectedLevel = scope === "subject" && state.schemaSubjectCompatibilityInherited ? "INHERIT_GLOBAL" : current || "BACKWARD";
  const level = labeledSelect("Compatibility level", levels, selectedLevel);
  const preview = actionButton("Preview", "button");
  ui.body.append(summaryRows([["Scope", target], ["Current effective level", current || "Unknown"]]), level.label, preview);
  let previewedLevel = "";

  const invalidate = () => {
    previewedLevel = "";
    ui.confirmation.value = "";
    ui.confirmationLabel.textContent = "Run preview to get the required confirmation";
    ui.result.textContent = "";
    ui.submit.disabled = true;
  };
  level.select.addEventListener("change", invalidate);
  preview.addEventListener("click", () => {
    previewedLevel = level.select.value;
    const required = compatibilityConfirmation(target, previewedLevel);
    ui.result.textContent = previewedLevel === "INHERIT_GLOBAL"
      ? `${target}: remove the subject override and inherit global ${state.schemaGlobalCompatibility || "policy"}.`
      : `${target}: ${current || "unknown"} → ${previewedLevel}. This changes the compatibility policy for future schema registrations.`;
    ui.confirmationLabel.textContent = `Type exactly: ${required}`;
    updateSubmit(ui, required);
  });
  ui.confirmation.addEventListener("input", () => updateSubmit(ui, previewedLevel ? compatibilityConfirmation(target, previewedLevel) : ""));
  ui.form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const required = compatibilityConfirmation(target, previewedLevel);
    if (!previewedLevel || ui.confirmation.value !== required) return;
    await runMutation(ui, async () => {
      if (previewedLevel === "INHERIT_GLOBAL") await inheritSchemaGlobalCompatibility(subject!, required);
      else {
        const input = { level: previewedLevel, confirmation: required };
        if (scope === "global") await updateSchemaGlobalCompatibility(input);
        else await updateSchemaSubjectCompatibility(subject!, input);
      }
      await refreshSchemaRegistry();
      dispatchSchemaRegistryChanged();
    });
  });
  showDialog(ui);
}

export function openSchemaDeleteDialog(kind: "version" | "subject"): void {
  const subject = state.selectedSchemaSubject;
  const version = state.selectedSchemaVersion;
  if (!subject || (kind === "version" && version === null)) return;
  const title = kind === "version" ? `Delete ${subject} v${version}` : `Delete subject ${subject}`;
  const ui = createDialog(title, "Schema deletion is checked for references by the server before it is applied.", true);
  const permanent = labeledCheckbox("Soft delete, then permanently delete", "The server performs the required soft-delete step first, then permanently removes the schema. This cannot be undone.");
  const preview = actionButton("Preview deletion", "button");
  ui.body.append(summaryRows(deleteSummary(kind, subject, version)), permanent.label, preview);
  let previewPermanent: boolean | null = null;

  const invalidate = () => {
    previewPermanent = null;
    ui.confirmation.value = "";
    ui.confirmationLabel.textContent = "Run preview to get the required confirmation";
    ui.result.textContent = "";
    ui.submit.disabled = true;
  };
  permanent.input.addEventListener("change", invalidate);
  preview.addEventListener("click", () => {
    previewPermanent = permanent.input.checked;
    const required = deleteConfirmation(kind, subject, version, previewPermanent);
    ui.result.textContent = deletionPreview(kind, subject, version, previewPermanent);
    ui.confirmationLabel.textContent = `Type exactly: ${required}`;
    updateSubmit(ui, required);
  });
  ui.confirmation.addEventListener("input", () => {
    const required = previewPermanent === null ? "" : deleteConfirmation(kind, subject, version, previewPermanent);
    updateSubmit(ui, required);
  });
  ui.form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (previewPermanent === null) return;
    const required = deleteConfirmation(kind, subject, version, previewPermanent);
    if (ui.confirmation.value !== required) return;
    await runMutation(ui, async () => {
      const input = { permanent: previewPermanent!, confirmation: required };
      if (kind === "version") await deleteSchemaVersion(subject, version!, input);
      else await deleteSchemaSubject(subject, input);
      await refreshSchemaRegistry();
      dispatchSchemaRegistryChanged();
    });
  });
  showDialog(ui);
}

interface DialogUI {
  dialog: HTMLDialogElement; form: HTMLFormElement; body: HTMLElement; result: HTMLElement;
  confirmationLabel: HTMLElement; confirmation: HTMLInputElement; submit: HTMLButtonElement;
}

function createDialog(title: string, description: string, danger = false): DialogUI {
  const dialog = document.createElement("dialog"); dialog.className = "editor-dialog schema-management-dialog";
  const form = document.createElement("form"); form.className = "editor-form"; form.method = "dialog";
  const heading = document.createElement("h2"); heading.textContent = title;
  const intro = document.createElement("p"); intro.textContent = description;
  const body = document.createElement("section"); body.className = "schema-management-body";
  const result = document.createElement("div"); result.className = "schema-diagnostics"; result.setAttribute("aria-live", "polite");
  const confirmationLabel = document.createElement("span"); confirmationLabel.textContent = "Run preview to get the required confirmation";
  const confirmation = document.createElement("input"); confirmation.autocomplete = "off";
  const confirmationField = document.createElement("label"); confirmationField.append(confirmationLabel, confirmation);
  const actions = document.createElement("div"); actions.className = "dialog-actions";
  const cancel = actionButton("Cancel", "button"); const submit = actionButton(danger ? "Delete" : "Apply", "submit");
  if (danger) submit.classList.add("danger"); else submit.classList.add("primary");
  submit.disabled = true; actions.append(cancel, submit); form.append(heading, intro, body, result, confirmationField, actions); dialog.append(form);
  cancel.addEventListener("click", () => dialog.close()); dialog.addEventListener("close", () => dialog.remove());
  return { dialog, form, body, result, confirmationLabel, confirmation, submit };
}

function showDialog(ui: DialogUI): void { document.body.append(ui.dialog); ui.dialog.showModal(); }
function actionButton(text: string, type: "button" | "submit"): HTMLButtonElement { const button = document.createElement("button"); button.type = type; button.textContent = text; return button; }

function labeledSelect(labelText: string, values: string[], selected: string): { label: HTMLLabelElement; select: HTMLSelectElement } {
  const label = document.createElement("label"); const span = document.createElement("span"); span.textContent = labelText;
  const select = document.createElement("select"); for (const value of values) select.add(new Option(value === "INHERIT_GLOBAL" ? "Inherit global policy" : value, value, value === selected, value === selected));
  label.append(span, select); return { label, select };
}

function labeledCheckbox(title: string, detail: string): { label: HTMLLabelElement; input: HTMLInputElement } {
  const label = document.createElement("label"); label.className = "schema-danger-option";
  const input = document.createElement("input"); input.type = "checkbox";
  const text = document.createElement("span"); const strong = document.createElement("strong"); strong.textContent = title;
  const small = document.createElement("small"); small.textContent = detail; text.append(strong, small); label.append(input, text); return { label, input };
}

function summaryRows(rows: Array<[string, string]>): HTMLElement {
  const summary = document.createElement("dl"); summary.className = "dialog-context";
  for (const [label, value] of rows) { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; summary.append(dt, dd); }
  return summary;
}

function deleteSummary(kind: "version" | "subject", subject: string, version: number | null): Array<[string, string]> {
  return [["Subject", subject], ["Target", kind === "version" ? `Version ${version}` : `${state.schemaVersions.length} loaded version(s)`], ["References", "Verified again by server before deletion"]];
}

function compatibilityConfirmation(target: string, level: string): string {
  return level === "INHERIT_GLOBAL" ? `INHERIT COMPATIBILITY ${target}` : `SET COMPATIBILITY ${target} ${level}`;
}
function deleteConfirmation(kind: "version" | "subject", subject: string, version: number | null, permanent: boolean): string {
  const base = kind === "version" ? `DELETE VERSION ${subject} v${version}` : `DELETE SUBJECT ${subject}`;
  return permanent ? `PERMANENT ${base}` : base;
}

function deletionPreview(kind: "version" | "subject", subject: string, version: number | null, permanent: boolean): string {
  const target = kind === "version" ? `${subject} version ${version}` : `${subject} and its ${state.schemaVersions.length} loaded version(s)`;
  return permanent ? `${target} will be permanently deleted after server-side reference checks.` : `${target} will be soft deleted after server-side reference checks.`;
}

function updateSubmit(ui: DialogUI, required: string): void { ui.submit.disabled = !required || ui.confirmation.value !== required; }

async function runMutation(ui: DialogUI, mutation: () => Promise<void>): Promise<void> {
  ui.form.setAttribute("aria-busy", "true"); ui.submit.disabled = true; ui.result.className = "schema-diagnostics"; ui.result.textContent = "Applying and verifying…";
  try { await mutation(); ui.dialog.close(); }
  catch (error) { ui.result.className = "schema-diagnostics error"; ui.result.textContent = error instanceof Error ? error.message : String(error); ui.submit.disabled = false; }
  finally { ui.form.setAttribute("aria-busy", "false"); }
}
