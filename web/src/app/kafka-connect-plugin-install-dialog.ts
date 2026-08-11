import { applyKafkaConnectPluginInstall, previewKafkaConnectPluginInstall } from "../api/client";
import type { KafkaConnectPluginInstallPreviewResponse } from "../api/kafka-connect-types";
import { setStatus } from "./render";
import { requestMutationRefresh } from "./session-refresh-watcher";

const activeUploads = new WeakMap<HTMLDialogElement, AbortController>();

export function openKafkaConnectPluginUploadDialog(): void {
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog connect-plugin-install-dialog";
  const form = document.createElement("form");
  form.method = "dialog";
  form.className = "editor-form";
  form.innerHTML = `<h2>Upload Kafka Connect plugin ZIP</h2><label><span>Owner ID</span><input name="owner" required maxlength="120" pattern="[A-Za-z0-9_.-]+" title="Letters, numbers, dot, underscore and hyphen only" placeholder="for example jcustenborder"></label><label><span>Plugin name</span><input name="plugin" required maxlength="160" pattern="[A-Za-z0-9_.-]+" title="Letters, numbers, dot, underscore and hyphen only"></label><label><span>Version</span><input name="version" required maxlength="80" pattern="[A-Za-z0-9_.+-]+"></label><label><span>Plugin ZIP archive</span><input name="archive" type="file" accept=".zip,application/zip" required></label><p class="form-hint">Owner ID, plugin name and version form the managed coordinate. Spaces are not allowed. The ZIP may come from any vendor and must contain Kafka Connect JAR files.</p>${uploadProgressHTML()}<div data-preview></div><p class="form-error" data-error role="alert"></p><div class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="submit" class="primary">Upload and preview</button></div>`;
  dialog.append(form);
  document.body.append(dialog);
  bindDialogLifecycle(dialog, form);
  bindValidationMessages(form);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const archive = required<HTMLInputElement>(form, '[name="archive"]').files?.[0];
    if (!archive) return;
    void preview(
      dialog,
      required<HTMLInputElement>(form, '[name="owner"]').value,
      required<HTMLInputElement>(form, '[name="plugin"]').value,
      required<HTMLInputElement>(form, '[name="version"]').value,
      archive,
    );
  });
  dialog.showModal();
}

async function preview(dialog: HTMLDialogElement, owner: string, plugin: string, version: string, archive: File): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]");
  error.textContent = "";
  const controller = new AbortController();
  activeUploads.get(dialog)?.abort();
  activeUploads.set(dialog, controller);
  setUploadBusy(dialog, true, 0, archive.size);
  try {
    const result = await previewKafkaConnectPluginInstall(owner, plugin, version, archive, controller.signal, (loaded, total) => setUploadBusy(dialog, true, loaded, total));
    renderPreview(dialog, owner, plugin, result);
  } catch (cause) {
    if (!(cause instanceof DOMException && cause.name === "AbortError")) error.textContent = message(cause);
  } finally {
    if (activeUploads.get(dialog) === controller) activeUploads.delete(dialog);
    if (dialog.isConnected) setUploadBusy(dialog, false, archive.size, archive.size);
  }
}

function renderPreview(dialog: HTMLDialogElement, owner: string, plugin: string, result: KafkaConnectPluginInstallPreviewResponse): void {
  const host = required<HTMLElement>(dialog, "[data-preview]");
  host.replaceChildren();
  const section = document.createElement("section");
  section.className = "connect-plugin-install-preview";
  const title = document.createElement("h3");
  title.textContent = "Installation preview";
  const list = document.createElement("dl");
  list.className = "details-list compact";
  appendDetail(list, "Coordinate", result.coordinate);
  appendDetail(list, "Archive", "Uploaded and validated locally");
  appendDetail(list, "Installed plugins", String(result.installed_plugin_count));
  appendDetail(list, "Worker restart", result.restart_required ? "Required and managed automatically" : "Not required");
  appendDetail(list, "Verification", "Managed plugin inventory and worker plugin API after restart");
  const label = document.createElement("label");
  const hint = document.createElement("span");
  hint.textContent = `Type exactly: ${result.confirmation}`;
  const confirmation = document.createElement("input");
  confirmation.autocomplete = "off";
  confirmation.dataset.pluginConfirmation = "true";
  label.append(hint, confirmation);
  const apply = document.createElement("button");
  apply.type = "button";
  apply.className = "danger";
  apply.textContent = "Install and restart worker";
  apply.onclick = () => void applyInstall(dialog, owner, plugin, result, confirmation.value, apply);
  section.append(title, list, label, apply);
  host.append(section);
}

async function applyInstall(dialog: HTMLDialogElement, owner: string, plugin: string, preview: KafkaConnectPluginInstallPreviewResponse, confirmation: string, button: HTMLButtonElement): Promise<void> {
  const error = required<HTMLElement>(dialog, "[data-error]");
  if (confirmation !== preview.confirmation) {
    error.textContent = `Type ${preview.confirmation} exactly`;
    return;
  }
  button.disabled = true;
  try {
    const operation = await applyKafkaConnectPluginInstall(owner, plugin, preview.version, preview.preview_token, confirmation, operationKey());
    dialog.close();
    setStatus(`Plugin installation started as operation ${operation.operation_id}; Kafka Connect will restart and verify the managed plugin`);
    requestMutationRefresh();
  } catch (cause) {
    error.textContent = message(cause);
    button.disabled = false;
  }
}

function uploadProgressHTML(): string {
  return `<div class="connect-plugin-upload-progress" data-upload-progress hidden role="status" aria-live="polite"><progress max="100"></progress><span>Preparing upload...</span></div>`;
}

function bindDialogLifecycle(dialog: HTMLDialogElement, form: HTMLFormElement): void {
  required<HTMLButtonElement>(form, "[data-cancel]").onclick = () => {
    activeUploads.get(dialog)?.abort();
    dialog.close();
  };
  dialog.addEventListener("close", () => {
    activeUploads.get(dialog)?.abort();
    dialog.remove();
  });
}

function bindValidationMessages(form: HTMLFormElement): void {
  form.addEventListener("invalid", (event) => {
    const input = event.target as HTMLInputElement;
    const label = input.name === "owner" ? "Owner ID" : input.name === "plugin" ? "Plugin name" : input.name === "version" ? "Version" : "Plugin ZIP archive";
    required<HTMLElement>(form, "[data-error]").textContent = `${label}: ${input.validationMessage}`;
  }, true);
}

function setUploadBusy(dialog: HTMLDialogElement, busy: boolean, loaded: number, total: number | null): void {
  const form = required<HTMLFormElement>(dialog, "form");
  const host = required<HTMLElement>(dialog, "[data-upload-progress]");
  const progress = required<HTMLProgressElement>(host, "progress");
  const status = required<HTMLElement>(host, "span");
  const submit = required<HTMLButtonElement>(form, 'button[type="submit"]');
  form.setAttribute("aria-busy", String(busy));
  submit.disabled = busy;
  submit.textContent = busy ? "Uploading..." : "Upload and preview";
  host.hidden = !busy;
  if (!busy) return;
  if (total && loaded < total) {
    const percent = Math.min(100, Math.round((loaded / total) * 100));
    progress.value = percent;
    status.textContent = `Uploading archive... ${percent}%`;
  } else if (total && loaded >= total) {
    progress.value = 100;
    status.textContent = "Upload complete. Validating archive...";
  } else {
    progress.removeAttribute("value");
    status.textContent = "Uploading archive...";
  }
}

function appendDetail(list: HTMLDListElement, label: string, value: string): void {
  const term = document.createElement("dt");
  term.textContent = label;
  const detail = document.createElement("dd");
  detail.textContent = value;
  list.append(term, detail);
}

function required<T extends Element>(root: ParentNode, selector: string): T {
  const value = root.querySelector<T>(selector);
  if (!value) throw new Error(`Missing ${selector}`);
  return value;
}

function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function operationKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
