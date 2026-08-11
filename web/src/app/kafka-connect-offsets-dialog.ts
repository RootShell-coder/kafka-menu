import { applyKafkaConnectorOffsets, loadKafkaConnectorOffsets, previewKafkaConnectorOffsets } from "../api/client";
import type { KafkaConnectOffset, KafkaConnectOffsetPreviewResponse } from "../api/kafka-connect-types";
import { hasCapability } from "./access";
import { createKafkaConnectOffsetEditor, formatKafkaConnectOffsets } from "./kafka-connect-offset-fields";
import { refreshKafkaConnectStatus } from "./kafka-connect";
import { appendJSONSyntax } from "./json-syntax";
import { requestMutationRefresh } from "./session-refresh-watcher";
import { state } from "./state";

export function openKafkaConnectOffsetsDialog(): void {
  const connector = state.connectConnectors.find((item) => item.name === state.selectedConnectorName);
  if (!connector) return;
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog kafka-connect-offset-dialog";
  const form = document.createElement("form");
  form.method = "dialog";
  form.className = "editor-form";
  form.innerHTML = `<h2>Connector offsets</h2><div class="dialog-context"><span>Connector</span><strong data-connector></strong><span>State</span><strong data-state></strong></div><p class="form-note">Offsets are typed fields. Large numeric values remain exact. Alter and reset require a stopped connector.</p><div data-offset-body><p class="empty-note">Loading connector offsets…</p></div><p class="form-error" data-error role="alert"></p><div class="dialog-actions"><button type="button" data-cancel>Close</button></div>`;
  form.querySelector<HTMLElement>("[data-connector]")!.textContent = connector.name;
  form.querySelector<HTMLElement>("[data-state]")!.textContent = connector.state || "Unknown";
  dialog.append(form);
  document.body.append(dialog);
  form.querySelector<HTMLButtonElement>("[data-cancel]")!.onclick = () => dialog.close();
  dialog.addEventListener("close", () => dialog.remove());
  dialog.showModal();
  void loadEditor(dialog, connector.name, connector.state);
}

async function loadEditor(dialog: HTMLDialogElement, name: string, connectorState: string): Promise<void> {
  const body = required<HTMLElement>(dialog, "[data-offset-body]");
  const error = required<HTMLElement>(dialog, "[data-error]");
  try {
    const response = await loadKafkaConnectorOffsets(name);
    const editor = createKafkaConnectOffsetEditor(response.offsets);
    const canMutate = hasCapability("kafka_connect.manage_offsets") && !state.data?.active_cluster.readonly && connectorState.toUpperCase() === "STOPPED";
    const controls = document.createElement("div");
    controls.className = "connect-offset-controls";
    const alter = button("Preview altered offsets", "primary", !canMutate);
    const reset = button("Preview reset", "danger", !canMutate);
    alter.onclick = () => void preview(dialog, name, "alter", editor.read());
    reset.onclick = () => void preview(dialog, name, "reset", []);
    controls.append(alter, reset);
    body.replaceChildren();
    if (response.truncated) body.append(note(`Showing the first ${response.offsets.length} of ${response.total} offsets.`));
    if (!canMutate) body.append(note(connectorState.toUpperCase() !== "STOPPED" ? "Stop the connector before changing offsets." : "Offset mutation is not allowed for this user or cluster."));
    body.append(editor.element, controls);
  } catch (cause) {
    body.replaceChildren(note("Connector offsets are unavailable."));
    error.textContent = message(cause);
  }
}

async function preview(dialog: HTMLDialogElement, name: string, action: "alter" | "reset", offsets: KafkaConnectOffset[]): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]");
  error.textContent = "";
  try {
    const result = await previewKafkaConnectorOffsets(name, action, offsets);
    renderPreview(dialog, name, result, offsets);
  } catch (cause) { error.textContent = message(cause); }
}

function renderPreview(dialog: HTMLDialogElement, name: string, result: KafkaConnectOffsetPreviewResponse, offsets: KafkaConnectOffset[]): void {
  dialog.querySelector("[data-offset-preview]")?.remove();
  const preview = document.createElement("section");
  preview.className = "connect-offset-preview";
  preview.dataset.offsetPreview = "true";
  const heading = document.createElement("h3");
  heading.textContent = result.action === "reset" ? "Reset preview" : "Alter preview";
  const columns = document.createElement("div");
  columns.className = "connect-offset-preview-columns";
  columns.append(previewJSON("Current offsets", result.current), previewJSON("Requested offsets", result.requested));
  const label = document.createElement("label");
  const hint = document.createElement("span");
  hint.textContent = `Type exactly: ${result.confirmation}`;
  const confirmation = document.createElement("input");
  confirmation.autocomplete = "off";
  confirmation.dataset.offsetConfirmation = "true";
  label.append(hint, confirmation);
  const apply = button(result.action === "reset" ? "Reset offsets" : "Alter offsets", "danger");
  apply.onclick = () => void applyPreview(dialog, name, result, offsets, confirmation.value, apply);
  preview.append(heading, columns, label, apply);
  required<HTMLElement>(dialog, "[data-offset-body]").append(preview);
  preview.scrollIntoView({ block: "nearest" });
}

async function applyPreview(dialog: HTMLDialogElement, name: string, preview: KafkaConnectOffsetPreviewResponse, offsets: KafkaConnectOffset[], confirmation: string, buttonElement: HTMLButtonElement): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]");
  if (confirmation !== preview.confirmation) { error.textContent = `Type ${preview.confirmation} exactly`; return; }
  buttonElement.disabled = true;
  try {
    await applyKafkaConnectorOffsets(name, preview.preview_token, confirmation, offsets, operationKey());
    dialog.close();
    await refreshKafkaConnectStatus();
    requestMutationRefresh();
  } catch (cause) {
    error.textContent = message(cause);
    buttonElement.disabled = false;
  }
}

function previewJSON(title: string, rows: KafkaConnectOffset[]): HTMLElement {
  const section = document.createElement("section");
  const heading = document.createElement("strong"); heading.textContent = title;
  const pre = document.createElement("pre"); appendJSONSyntax(pre, formatKafkaConnectOffsets(rows));
  section.append(heading, pre);
  return section;
}

function button(label: string, className = "", disabled = false): HTMLButtonElement {
  const element = document.createElement("button"); element.type = "button"; element.textContent = label; element.className = className; element.disabled = disabled; return element;
}
function note(value: string): HTMLElement { const element = document.createElement("p"); element.className = "form-note"; element.textContent = value; return element; }
function required<T extends Element>(root: ParentNode, selector: string): T { const value = root.querySelector<T>(selector); if (!value) throw new Error(`Missing ${selector}`); return value; }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function operationKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
