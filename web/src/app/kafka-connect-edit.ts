import { controlKafkaConnector, createKafkaConnector, deleteKafkaConnector, restartKafkaConnectorTask, validateKafkaConnector } from "../api/client";
import { bindConfigEditor, configEditorHTML, readConnectorConfig, showValidation } from "./kafka-connect-config-form";
import { previewConnectorConfigUpdate } from "./kafka-connect-config-preview";
import { refreshKafkaConnectStatus } from "./kafka-connect";
import { requestMutationRefresh } from "./session-refresh-watcher";
import { state } from "./state";

type ConnectAction = "create" | "update" | "pause" | "resume" | "stop" | "restart" | "restart-task" | "delete";

export function openKafkaConnectEditor(action: ConnectAction): void {
  const selected = state.connectConnectors.find((item) => item.name === state.selectedConnectorName);
  const name = action === "create" ? "" : selected?.name ?? "";
  if (action !== "create" && !name) return;
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog kafka-connect-editor-dialog";
  const form = document.createElement("form");
  form.method = "dialog";
  form.className = "editor-form";
  form.innerHTML = editorHTML(action, name, selected?.tasks.map((task) => task.id) ?? []);
  dialog.append(form);
  document.body.append(dialog);
  const error = form.querySelector<HTMLElement>("[data-error]")!;
  form.querySelector<HTMLButtonElement>("[data-cancel]")!.onclick = () => dialog.close();
  dialog.addEventListener("close", () => dialog.remove());
  if (action === "create" || action === "update") bindConfigEditor(form, (value) => { error.textContent = value; });
  form.querySelector<HTMLButtonElement>("[data-validate]")?.addEventListener("click", async () => {
    try {
      const config = readConnectorConfig(form);
      const plugin = String(config["connector.class"] ?? "").trim();
      if (!plugin) throw new Error("connector.class is required");
      const result = await validateKafkaConnector(plugin, config);
      error.textContent = showValidation(form, result);
    } catch (cause) { error.textContent = message(cause); }
  });
  form.addEventListener("submit", (event) => { event.preventDefault(); void submit(action, name, form, error, dialog); });
  dialog.showModal();
}

async function submit(action: ConnectAction, selectedName: string, form: HTMLFormElement, error: HTMLElement, dialog: HTMLDialogElement): Promise<void> {
  const name = action === "create" ? value(form, "name") : selectedName;
  const confirmation = value(form, "confirmation");
  if (action === "update") {
    await previewConnectorConfigUpdate(form, name, readConnectorConfig(form), (value) => { error.textContent = value; }, async () => { dialog.close(); await refreshKafkaConnectStatus(); requestMutationRefresh(); });
    return;
  }
  if (!name || confirmation !== name) { error.textContent = `Type ${name || "the connector name"} to confirm`; return; }
  const key = globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`;
  try {
    if (action === "create") await createKafkaConnector(name, readConnectorConfig(form), confirmation, key);
    else if (action === "delete") await deleteKafkaConnector(name, confirmation, key);
    else if (action === "restart-task") await restartKafkaConnectorTask(name, Number(value(form, "task")), confirmation, key);
    else await controlKafkaConnector(name, action, confirmation, key, checked(form, "include-tasks"), checked(form, "only-failed"));
    dialog.close();
    await refreshKafkaConnectStatus();
    requestMutationRefresh();
  } catch (cause) { error.textContent = message(cause); }
}

function editorHTML(action: ConnectAction, name: string, tasks: number[]): string {
  const config = action === "create" || action === "update";
  const restart = action === "restart";
  const title = ({ create: "Create connector", update: "Replace connector configuration", pause: "Pause connector", resume: "Resume connector", stop: "Stop connector", restart: "Restart connector", "restart-task": "Restart connector task", delete: "Delete connector" } as const)[action];
  return `<h2>${title}</h2>
    ${action === "create" ? `<label><span>Connector name</span><input name="name" required autocomplete="off" placeholder="orders-sink"></label>` : `<div class="dialog-context"><span>Connector</span><strong>${escapeHTML(name)}</strong></div>`}
    ${config ? `${action === "update" ? '<p class="form-warning">Saved values are write-only and are not loaded. This operation replaces the complete connector configuration.</p>' : ""}${configEditorHTML(state.connectPlugins)}` : ""}
    ${restart ? `<label><input name="include-tasks" type="checkbox" checked> Restart tasks</label><label><input name="only-failed" type="checkbox"> Only failed instances</label>` : ""}
    ${action === "restart-task" ? `<label>Task <select name="task">${tasks.map((task) => `<option>${task}</option>`).join("")}</select></label>` : ""}
    ${action === "update" ? "" : `<label><span>Confirmation</span><small>Type ${escapeHTML(name || "the new connector name")} exactly</small><input name="confirmation" required autocomplete="off"></label>`}
    <p class="form-error" data-error role="alert"></p>
    <div class="dialog-actions"><button type="button" data-cancel>Cancel</button>${config ? `<button type="button" data-validate>Validate</button>` : ""}<button type="submit" class="${action === "delete" ? "danger" : "primary"}">${action === "update" ? "Preview changes" : title}</button></div>`;
}

function value(form: HTMLFormElement, name: string): string { return form.querySelector<HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement>(`[name="${name}"]`)?.value.trim() ?? ""; }
function checked(form: HTMLFormElement, name: string): boolean { return form.querySelector<HTMLInputElement>(`[name="${name}"]`)?.checked ?? false; }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function escapeHTML(value: string): string { const node = document.createElement("span"); node.textContent = value; return node.innerHTML; }
