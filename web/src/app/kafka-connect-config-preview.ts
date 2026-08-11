import { previewKafkaConnectorConfig, updateKafkaConnector } from "../api/client";
import type { KafkaConnectConfigPreviewResponse } from "../api/kafka-connect-types";
import { showValidation } from "./kafka-connect-config-form";

export async function previewConnectorConfigUpdate(form: HTMLFormElement, name: string, config: Record<string, string>, report: (message: string) => void, applied: () => Promise<void>): Promise<void> {
  form.querySelector("[data-config-preview]")?.remove();
  try {
    const result = await previewKafkaConnectorConfig(name, config);
    report(showValidation(form, result.validation));
    renderConfigPreview(form, name, config, result, report, applied);
  } catch (cause) { report(message(cause)); }
}

function renderConfigPreview(form: HTMLFormElement, name: string, config: Record<string, string>, result: KafkaConnectConfigPreviewResponse, report: (message: string) => void, applied: () => Promise<void>): void {
  const section = document.createElement("section");
  section.className = "connect-config-preview";
  section.dataset.configPreview = "true";
  const heading = document.createElement("h3"); heading.textContent = "Configuration diff";
  const grid = document.createElement("div"); grid.className = "connect-config-diff";
  grid.append(diffGroup("Added", result.diff.added), diffGroup("Changed", result.diff.changed), diffGroup("Removed", result.diff.removed), diffGroup("Write-only preserved", result.diff.preserved_secret_keys));
  const unchanged = document.createElement("p"); unchanged.className = "form-note"; unchanged.textContent = `${result.diff.unchanged_count} unchanged properties. Values are never included in this preview.`;
  const label = document.createElement("label");
  const hint = document.createElement("span"); hint.textContent = `Type exactly: ${result.confirmation}`;
  const confirmation = document.createElement("input"); confirmation.autocomplete = "off";
  label.append(hint, confirmation);
  const apply = document.createElement("button"); apply.type = "button"; apply.className = "primary"; apply.textContent = "Replace configuration"; apply.disabled = !result.can_apply;
  apply.addEventListener("click", async () => {
    if (confirmation.value !== result.confirmation) { report(`Type ${result.confirmation} exactly`); return; }
    apply.disabled = true;
    try {
      await updateKafkaConnector(name, config, result.preview_token, confirmation.value, operationKey());
      await applied();
    } catch (cause) { report(message(cause)); apply.disabled = !result.can_apply; }
  });
  section.append(heading, grid, unchanged, label, apply);
  form.querySelector(".dialog-actions")?.before(section);
  section.scrollIntoView({ block: "nearest" });
}

function diffGroup(label: string, keys: string[]): HTMLElement {
  const section = document.createElement("section");
  const heading = document.createElement("strong"); heading.textContent = `${label} (${keys.length})`;
  const list = document.createElement("ul");
  if (!keys.length) { const item = document.createElement("li"); item.textContent = "None"; list.append(item); }
  else keys.forEach((key) => { const item = document.createElement("li"); const code = document.createElement("code"); code.textContent = key; item.append(code); list.append(item); });
  section.append(heading, list);
  return section;
}

function operationKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
