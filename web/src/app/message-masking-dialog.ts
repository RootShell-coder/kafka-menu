import {
  loadMessageMasking,
  updateMessageMasking,
  type MessageMaskingConfig,
  type MessageMaskingMode,
  type MessageMaskingRule,
} from "../api/message-masking-client";
import { setStatus } from "./render";

const dialog = required("#message-masking-dialog", HTMLDialogElement);
const form = required("#message-masking-form", HTMLFormElement);
const mode = required("#message-masking-mode", HTMLSelectElement);
const replacement = required("#message-masking-replacement", HTMLInputElement);
const rules = required("#message-masking-rules", HTMLElement);
const addRule = required("#message-masking-add-rule", HTMLButtonElement);
const preview = required("#message-masking-preview", HTMLElement);
const requiredConfirmation = required("#message-masking-required", HTMLElement);
const confirmation = required("#message-masking-confirmation", HTMLInputElement);
const error = required("#message-masking-error", HTMLElement);
const previewButton = required("#message-masking-preview-button", HTMLButtonElement);
const save = required("#message-masking-save", HTMLButtonElement);
const cancel = required("#message-masking-cancel", HTMLButtonElement);

let bound = false;
let previewSignature = "";
let abort: AbortController | null = null;

export async function openMessageMaskingDialog(): Promise<void> {
  bindOnce();
  abort?.abort();
  abort = new AbortController();
  setBusy(true);
  error.textContent = "";
  preview.hidden = true;
  confirmation.value = "";
  save.disabled = true;
  if (!dialog.open) dialog.showModal();
  try {
    const response = await loadMessageMasking(abort.signal);
    mode.value = response.config.mode;
    replacement.value = response.config.replacement;
    requiredConfirmation.textContent = response.confirmation;
    renderRules(response.config.rules);
  } catch (cause) {
    if (!(cause instanceof DOMException && cause.name === "AbortError")) error.textContent = errorMessage(cause);
  } finally {
    setBusy(false);
  }
}

function bindOnce(): void {
  if (bound) return;
  bound = true;
  addRule.addEventListener("click", () => { appendRule({ description: "", topic_pattern: "", json_paths: [] }); invalidatePreview(); });
  form.addEventListener("input", (event) => { if (event.target !== confirmation) invalidatePreview(); });
  confirmation.addEventListener("input", updateSaveState);
  previewButton.addEventListener("click", showPreview);
  cancel.addEventListener("click", closeDialog);
  form.addEventListener("submit", (event) => { event.preventDefault(); void savePolicy(); });
  dialog.addEventListener("close", () => abort?.abort());
}

function renderRules(items: MessageMaskingRule[]): void {
  rules.replaceChildren();
  for (const item of items) appendRule(item);
}

function appendRule(rule: MessageMaskingRule): void {
  const row = document.createElement("section");
  row.className = "message-masking-rule";
  const description = field("Description", "input", rule.description);
  const topic = field("Topic regex", "input", rule.topic_pattern);
  const paths = field("JSON paths, one per line", "textarea", rule.json_paths.join("\n"));
  const remove = document.createElement("button");
  remove.type = "button";
  remove.className = "danger";
  remove.textContent = "Remove";
  remove.addEventListener("click", () => { row.remove(); invalidatePreview(); });
  row.append(description.label, topic.label, paths.label, remove);
  row.dataset.descriptionInput = description.control.id;
  row.dataset.topicInput = topic.control.id;
  row.dataset.pathsInput = paths.control.id;
  rules.append(row);
}

function field(labelText: string, kind: "input" | "textarea", value: string): {label: HTMLLabelElement; control: HTMLInputElement | HTMLTextAreaElement} {
  const label = document.createElement("label");
  label.append(document.createTextNode(labelText));
  const control = document.createElement(kind);
  control.id = `masking-${kind}-${crypto.randomUUID()}`;
  control.value = value;
  label.append(control);
  return { label, control };
}

function collectConfig(): MessageMaskingConfig {
  const config: MessageMaskingConfig = {
    mode: mode.value as MessageMaskingMode,
    replacement: replacement.value,
    rules: [],
  };
  for (const row of rules.querySelectorAll<HTMLElement>(".message-masking-rule")) {
    const description = controlValue(row.dataset.descriptionInput);
    const topicPattern = controlValue(row.dataset.topicInput).trim();
    const jsonPaths = controlValue(row.dataset.pathsInput).split(/\r?\n|,/).map((item) => item.trim()).filter(Boolean);
    if (!topicPattern) throw new Error("Every masking rule requires a topic regex");
    try { new RegExp(topicPattern); } catch { throw new Error(`Invalid topic regex: ${topicPattern}`); }
    if (jsonPaths.some((path) => path.replace(/^\$\.?/, "").split(".").some((part) => !part))) throw new Error(`A JSON path in ${topicPattern} contains an empty segment`);
    config.rules.push({ description, topic_pattern: topicPattern, json_paths: jsonPaths });
  }
  if (!config.replacement) throw new Error("Mask replacement is required");
  return config;
}

function showPreview(): void {
  try {
    const config = collectConfig();
    previewSignature = JSON.stringify(config);
    const behavior = config.mode === "none"
      ? "Masking will be disabled."
      : config.mode === "json_show_by_default"
        ? "Listed JSON paths will be replaced; other fields remain visible."
        : "All JSON scalar values will be replaced except listed paths; unstructured payloads will be hidden.";
    preview.textContent = `${behavior} ${config.rules.length} topic rule(s); replacement: ${config.replacement}`;
    preview.hidden = false;
    error.textContent = "";
    updateSaveState();
  } catch (cause) {
    previewSignature = "";
    preview.hidden = true;
    save.disabled = true;
    error.textContent = errorMessage(cause);
  }
}

async function savePolicy(): Promise<void> {
  try {
    const config = collectConfig();
    if (JSON.stringify(config) !== previewSignature) throw new Error("Preview the current policy before saving");
    if (confirmation.value !== requiredConfirmation.textContent) throw new Error(`Type ${requiredConfirmation.textContent} exactly`);
    setBusy(true);
    await updateMessageMasking(config, confirmation.value);
    setStatus("Message masking policy updated");
    closeDialog();
  } catch (cause) {
    error.textContent = errorMessage(cause);
  } finally {
    setBusy(false);
  }
}

function invalidatePreview(): void {
  previewSignature = "";
  preview.hidden = true;
  save.disabled = true;
  error.textContent = "";
}

function updateSaveState(): void {
  let current = "";
  try { current = JSON.stringify(collectConfig()); } catch { /* Preview reports validation details. */ }
  save.disabled = !previewSignature || current !== previewSignature || confirmation.value !== requiredConfirmation.textContent;
}

function setBusy(busy: boolean): void {
  previewButton.disabled = busy;
  addRule.disabled = busy;
  if (busy) save.disabled = true;
}

function closeDialog(): void {
  abort?.abort();
  if (dialog.open) dialog.close();
}

function controlValue(id: string | undefined): string {
  const element = id ? document.getElementById(id) : null;
  return element instanceof HTMLInputElement || element instanceof HTMLTextAreaElement ? element.value : "";
}

function required<T extends Element>(selector: string, type: {new(): T}): T {
  const element = document.querySelector(selector);
  if (!(element instanceof type)) throw new Error(`Missing required element: ${selector}`);
  return element;
}

function errorMessage(value: unknown): string { return value instanceof Error ? value.message : String(value); }
