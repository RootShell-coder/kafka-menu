import { applyKafkaConnectPluginRemove, previewKafkaConnectPluginRemove } from "../api/client";
import type { KafkaConnectManagedPlugin, KafkaConnectPluginRemovePreviewResponse } from "../api/kafka-connect-types";
import { setStatus } from "./render";
import { requestMutationRefresh } from "./session-refresh-watcher";

export function openKafkaConnectPluginRemoveDialog(plugin: KafkaConnectManagedPlugin): void {
  if (!plugin.installed || !plugin.installed_version) return;
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog connect-plugin-install-dialog";
  const form = document.createElement("form");
  form.method = "dialog"; form.className = "editor-form";
  form.innerHTML = `<h2>Remove plugin</h2><div class="dialog-context"><span>Installed plugin</span><strong data-coordinate></strong></div><p class="form-warning">Removal restarts the selected Kafka Connect worker and can stop connectors that depend on this plugin.</p><div data-preview></div><p class="form-error" data-error role="alert"></p><div class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="submit" class="danger">Preview removal</button></div>`;
  required<HTMLElement>(form, "[data-coordinate]").textContent = `${plugin.owner}/${plugin.name}:${plugin.installed_version}`;
  dialog.append(form); document.body.append(dialog);
  required<HTMLButtonElement>(form, "[data-cancel]").onclick = () => dialog.close();
  dialog.addEventListener("close", () => dialog.remove());
  form.addEventListener("submit", (event) => { event.preventDefault(); void preview(dialog, plugin); });
  dialog.showModal();
}

async function preview(dialog: HTMLDialogElement, plugin: KafkaConnectManagedPlugin): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]"); error.textContent = "";
  try {
    const result = await previewKafkaConnectPluginRemove(plugin.owner, plugin.name, plugin.installed_version!);
    const host = required<HTMLElement>(dialog, "[data-preview]"); host.replaceChildren();
    const section = document.createElement("section"); section.className = "connect-plugin-install-preview";
    const label = document.createElement("label"); const hint = document.createElement("span"); hint.textContent = `Type exactly: ${result.confirmation}`;
    const confirmation = document.createElement("input"); confirmation.autocomplete = "off"; label.append(hint, confirmation);
    const apply = document.createElement("button"); apply.type = "button"; apply.className = "danger"; apply.textContent = "Remove and restart worker";
    apply.onclick = () => void applyRemoval(dialog, result, confirmation.value, apply);
    section.append(label, apply); host.append(section);
  } catch (cause) { error.textContent = message(cause); }
}

async function applyRemoval(dialog: HTMLDialogElement, preview: KafkaConnectPluginRemovePreviewResponse, confirmation: string, button: HTMLButtonElement): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]");
  if (confirmation !== preview.confirmation) { error.textContent = `Type ${preview.confirmation} exactly`; return; }
  button.disabled = true;
  try {
    const operation = await applyKafkaConnectPluginRemove(preview.owner, preview.plugin, preview.version, preview.preview_token, confirmation, operationKey());
    dialog.close(); setStatus(`Plugin removal started as operation ${operation.operation_id}`); requestMutationRefresh();
  } catch (cause) { error.textContent = message(cause); button.disabled = false; }
}

function required<T extends Element>(root: ParentNode, selector: string): T { const value = root.querySelector<T>(selector); if (!value) throw new Error(`Missing ${selector}`); return value; }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function operationKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
