import {
  createPlatformEndpoint,
  deletePlatformEndpoint,
  loadPlatformEndpoints,
  selectPlatformEndpoint,
  updatePlatformEndpoint,
} from "../api/client";
import type { PlatformEndpointKind, PlatformEndpointMutation, PlatformEndpointRow } from "../api/types";
import { setStatus } from "./render";
import { state } from "./state";
import { escapeAttribute, escapeHTML, statusBadge } from "./utils";

const kinds: Array<{ value: PlatformEndpointKind; label: string }> = [
  { value: "schema_registry", label: "Schema Registry" },
  { value: "ksqldb", label: "ksqlDB" },
  { value: "kafka_connect", label: "Kafka Connect" },
];

export function openPlatformEndpointManager(): void {
  document.querySelector<HTMLDialogElement>(".platform-endpoint-dialog")?.remove();
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog platform-endpoint-dialog";
  dialog.innerHTML = managerMarkup();
  document.body.append(dialog);
  const model = { kind: "schema_registry" as PlatformEndpointKind, rows: [] as PlatformEndpointRow[], editing: null as PlatformEndpointRow | null };
  bindManager(dialog, model);
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  dialog.showModal();
  void refreshManager(dialog, model);
}

function managerMarkup(): string {
  const cluster = state.data?.active_cluster;
  return `<section class="platform-endpoint-manager">
    <header><div><h2>Platform endpoints</h2><p>${escapeHTML(cluster?.name ?? "Active cluster")} · session-scoped selection and write-only credentials.</p></div><button type="button" data-close aria-label="Close">×</button></header>
    <div class="platform-endpoint-toolbar"><label>Platform <select data-kind>${kinds.map((kind) => `<option value="${kind.value}">${kind.label}</option>`).join("")}</select></label><button type="button" class="primary" data-new>New endpoint</button></div>
    <div class="platform-endpoint-error" data-list-error aria-live="polite"></div>
    <div class="table-frame"><table><thead><tr><th>Name</th><th>Health</th><th>Default</th><th>Selected</th><th>Auth</th><th>Task logs</th><th>Limits</th><th>Actions</th></tr></thead><tbody data-rows></tbody></table></div>
    <form data-editor hidden>
      <h3 data-editor-title>Endpoint</h3>
      <div class="form-grid">
        <label>Name <input name="name" maxlength="120" required autocomplete="off"></label>
        <label>URL <input name="url" type="url" placeholder="Leave empty on edit to keep saved URL" autocomplete="off"></label>
        <label>Request timeout (ms) <input name="timeout" type="number" min="100" max="120000" value="10000" required></label>
        <label>Maximum rows <input name="rows" type="number" min="1" max="500" value="500" required></label>
        <label>Maximum bytes <input name="bytes" type="number" min="1024" max="33554432" value="33554432" required></label>
        <label>Credentials <select name="credential_action"><option value="preserve">Keep saved / none</option><option value="basic">Replace with Basic auth</option><option value="bearer">Replace with Bearer token</option><option value="clear">Remove saved credentials</option></select></label>
        <label data-username hidden>Username <input name="username" autocomplete="username"></label>
        <label data-password hidden>Password <input name="password" type="password" autocomplete="new-password"></label>
        <label class="wide-field" data-token hidden>Bearer token <input name="token" type="password" autocomplete="new-password"></label>
        <label data-task-logs hidden>Task log links <select name="task_log_action"><option value="preserve">Keep saved / none</option><option value="replace">Replace template</option><option value="clear">Remove template</option></select></label>
        <label class="wide-field" data-task-log-template hidden>Task log URL template <input name="task_log_template" type="url" maxlength="2048" placeholder="https://logs.example/search?connector={connector}&amp;task={task}" autocomplete="off"><small>Required placeholders: <code>{connector}</code> and <code>{task}</code>. The saved template is never returned to the browser.</small></label>
      </div>
      <div class="editor-toggles"><label><input name="enabled" type="checkbox" checked> Enabled</label><label><input name="default" type="checkbox"> Default for new sessions</label></div>
      <p class="field-hint">Saved URL and credentials are never loaded into this form. Leave URL empty while editing to preserve it.</p>
      <p class="form-error" data-form-error role="alert"></p>
      <footer class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="submit" class="primary">Save endpoint</button></footer>
    </form>
  </section>`;
}

function bindManager(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }): void {
  dialog.querySelector("[data-close]")?.addEventListener("click", () => dialog.close());
  dialog.querySelector<HTMLSelectElement>("[data-kind]")!.addEventListener("change", (event) => {
    model.kind = (event.currentTarget as HTMLSelectElement).value as PlatformEndpointKind;
    closeEditor(dialog, model);
    void refreshManager(dialog, model);
  });
  dialog.querySelector("[data-new]")?.addEventListener("click", () => openEditor(dialog, model, null));
  dialog.querySelector("[data-cancel]")?.addEventListener("click", () => closeEditor(dialog, model));
  dialog.querySelector<HTMLSelectElement>('[name="credential_action"]')!.addEventListener("change", () => renderCredentialFields(dialog));
  dialog.querySelector<HTMLSelectElement>('[name="task_log_action"]')!.addEventListener("change", () => renderTaskLogFields(dialog, model.kind));
  dialog.querySelector<HTMLFormElement>("[data-editor]")!.addEventListener("submit", (event) => {
    event.preventDefault();
    void saveEndpoint(dialog, model);
  });
}

async function refreshManager(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }): Promise<void> {
  const body = dialog.querySelector<HTMLTableSectionElement>("[data-rows]")!;
  body.innerHTML = `<tr><td colspan="8" class="empty-cell">Loading endpoints</td></tr>`;
  dialog.querySelector<HTMLElement>("[data-list-error]")!.textContent = "";
  try {
    model.rows = (await loadPlatformEndpoints(model.kind)).endpoints ?? [];
    renderRows(dialog, model);
  } catch (error) {
    body.innerHTML = `<tr><td colspan="8" class="empty-cell">Endpoints unavailable</td></tr>`;
    dialog.querySelector<HTMLElement>("[data-list-error]")!.textContent = errorMessage(error);
  }
}

function renderRows(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }): void {
  const body = dialog.querySelector<HTMLTableSectionElement>("[data-rows]")!;
  body.replaceChildren();
  if (!model.rows.length) {
    body.innerHTML = `<tr><td colspan="8" class="empty-cell">No ${escapeHTML(kindLabel(model.kind))} endpoints</td></tr>`;
    return;
  }
  for (const endpoint of model.rows) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${escapeHTML(endpoint.name)}</td><td>${statusBadge(endpoint.health_status, endpoint.health_status === "online" ? "success" : endpoint.health_status === "offline" ? "danger" : "neutral")}</td><td>${endpoint.default ? "Yes" : "-"}</td><td>${endpoint.selected ? "Current session" : "-"}</td><td>${endpoint.credentials_configured ? "Configured" : "None"}</td><td>${model.kind === "kafka_connect" ? endpoint.task_log_links_configured ? "Configured" : "None" : "-"}</td><td>${endpoint.row_limit} rows · ${formatBytes(endpoint.byte_limit)}</td><td><div class="row-actions"><button type="button" data-select="${escapeAttribute(endpoint.id)}" ${endpoint.selected || !endpoint.enabled ? "disabled" : ""}>Select</button><button type="button" data-edit="${escapeAttribute(endpoint.id)}">Edit</button><button type="button" class="danger" data-delete="${escapeAttribute(endpoint.id)}">Delete</button></div></td>`;
    row.querySelector("[data-select]")?.addEventListener("click", () => void selectEndpoint(dialog, model, endpoint));
    row.querySelector("[data-edit]")?.addEventListener("click", () => openEditor(dialog, model, endpoint));
    row.querySelector("[data-delete]")?.addEventListener("click", () => void confirmDeletion(dialog, model, endpoint));
    body.append(row);
  }
}

function openEditor(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }, endpoint: PlatformEndpointRow | null): void {
  model.editing = endpoint;
  const form = dialog.querySelector<HTMLFormElement>("[data-editor]")!;
  form.hidden = false;
  form.reset();
  form.querySelector<HTMLElement>("[data-editor-title]")!.textContent = endpoint ? `Edit ${endpoint.name}` : `New ${kindLabel(model.kind)} endpoint`;
  (form.elements.namedItem("name") as HTMLInputElement).value = endpoint?.name ?? "";
  (form.elements.namedItem("url") as HTMLInputElement).required = !endpoint;
  setInput(form, "timeout", String(endpoint?.request_timeout_ms ?? 10000));
  setInput(form, "rows", String(endpoint?.row_limit ?? 500));
  setInput(form, "bytes", String(endpoint?.byte_limit ?? 33554432));
  (form.elements.namedItem("enabled") as HTMLInputElement).checked = endpoint?.enabled ?? true;
  (form.elements.namedItem("default") as HTMLInputElement).checked = endpoint?.default ?? false;
  (form.elements.namedItem("credential_action") as HTMLSelectElement).value = "preserve";
  (form.elements.namedItem("task_log_action") as HTMLSelectElement).value = "preserve";
  form.querySelector<HTMLElement>("[data-form-error]")!.textContent = "";
  renderCredentialFields(dialog);
  renderTaskLogFields(dialog, model.kind);
  (form.elements.namedItem("name") as HTMLInputElement).focus();
}

async function saveEndpoint(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }): Promise<void> {
  const form = dialog.querySelector<HTMLFormElement>("[data-editor]")!;
  const request = endpointRequest(form, model.kind);
  const error = form.querySelector<HTMLElement>("[data-form-error]")!;
  error.textContent = "";
  try {
    if (model.editing) await updatePlatformEndpoint(model.editing.id, request);
    else await createPlatformEndpoint(request);
    setStatus(`${kindLabel(model.kind)} endpoint saved`);
    closeEditor(dialog, model);
    await refreshManager(dialog, model);
  } catch (reason) {
    error.textContent = errorMessage(reason);
  }
}

function endpointRequest(form: HTMLFormElement, kind: PlatformEndpointKind): PlatformEndpointMutation {
  const action = (form.elements.namedItem("credential_action") as HTMLSelectElement).value;
  const request: PlatformEndpointMutation = {
    kind, name: input(form, "name"), url: input(form, "url") || undefined,
    enabled: checked(form, "enabled"), default: checked(form, "default"),
    request_timeout_ms: numberInput(form, "timeout"), row_limit: numberInput(form, "rows"), byte_limit: numberInput(form, "bytes"),
  };
  if (action === "basic") request.credential = { auth_type: "basic", username: input(form, "username"), password: input(form, "password") };
  if (action === "bearer") request.credential = { auth_type: "bearer", bearer_token: input(form, "token") };
  if (action === "clear") request.clear_credential = true;
  const taskLogAction = (form.elements.namedItem("task_log_action") as HTMLSelectElement).value;
  if (kind === "kafka_connect" && taskLogAction === "replace") request.task_log_url_template = input(form, "task_log_template");
  if (kind === "kafka_connect" && taskLogAction === "clear") request.task_log_url_template = "";
  return request;
}

async function selectEndpoint(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }, endpoint: PlatformEndpointRow): Promise<void> {
  try {
    await selectPlatformEndpoint(endpoint.id);
    setStatus(`${endpoint.name} selected for this session`);
    await refreshManager(dialog, model);
  } catch (error) {
    dialog.querySelector<HTMLElement>("[data-list-error]")!.textContent = errorMessage(error);
  }
}

async function confirmDeletion(dialog: HTMLDialogElement, model: { kind: PlatformEndpointKind; rows: PlatformEndpointRow[]; editing: PlatformEndpointRow | null }, endpoint: PlatformEndpointRow): Promise<void> {
  const confirmation = await endpointDeleteConfirmation(endpoint.name);
  if (!confirmation) return;
  try {
    await deletePlatformEndpoint(endpoint.id, confirmation);
    setStatus(`${endpoint.name} deleted`);
    await refreshManager(dialog, model);
  } catch (error) {
    dialog.querySelector<HTMLElement>("[data-list-error]")!.textContent = errorMessage(error);
  }
}

function endpointDeleteConfirmation(name: string): Promise<string> {
  return new Promise((resolve) => {
    const confirmation = document.createElement("dialog");
    confirmation.className = "editor-dialog platform-endpoint-delete-dialog";
    confirmation.innerHTML = `<form method="dialog" class="editor-form">
      <h2>Delete platform endpoint</h2>
      <p>This removes the endpoint and its locally stored write-only credential.</p>
      <label>Type exactly <code>${escapeHTML(name)}</code><input autocomplete="off" aria-label="Endpoint deletion confirmation"></label>
      <footer class="dialog-actions"><button type="button" data-cancel>Cancel</button><button type="submit" class="danger" disabled>Delete endpoint</button></footer>
    </form>`;
    document.body.append(confirmation);
    const input = confirmation.querySelector<HTMLInputElement>("input")!;
    const submit = confirmation.querySelector<HTMLButtonElement>('button[type="submit"]')!;
    input.addEventListener("input", () => { submit.disabled = input.value !== name; });
    confirmation.querySelector("[data-cancel]")?.addEventListener("click", () => confirmation.close("cancel"));
    confirmation.addEventListener("close", () => {
      const value = confirmation.returnValue === "cancel" ? "" : input.value;
      confirmation.remove();
      resolve(value);
    }, { once: true });
    confirmation.showModal();
    input.focus();
  });
}

function renderCredentialFields(dialog: HTMLDialogElement): void {
  const action = dialog.querySelector<HTMLSelectElement>('[name="credential_action"]')!.value;
  dialog.querySelector<HTMLElement>("[data-username]")!.hidden = action !== "basic";
  dialog.querySelector<HTMLElement>("[data-password]")!.hidden = action !== "basic";
  dialog.querySelector<HTMLElement>("[data-token]")!.hidden = action !== "bearer";
}

function renderTaskLogFields(dialog: HTMLDialogElement, kind: PlatformEndpointKind): void {
  const supported = kind === "kafka_connect";
  const action = dialog.querySelector<HTMLSelectElement>('[name="task_log_action"]')!.value;
  dialog.querySelector<HTMLElement>("[data-task-logs]")!.hidden = !supported;
  dialog.querySelector<HTMLElement>("[data-task-log-template]")!.hidden = !supported || action !== "replace";
}

function closeEditor(dialog: HTMLDialogElement, model: { editing: PlatformEndpointRow | null }): void { model.editing = null; dialog.querySelector<HTMLFormElement>("[data-editor]")!.hidden = true; }
function kindLabel(kind: PlatformEndpointKind): string { return kinds.find((item) => item.value === kind)?.label ?? kind; }
function formatBytes(value: number): string { return value >= 1048576 ? `${Math.round(value / 1048576)} MiB` : `${value} bytes`; }
function input(form: HTMLFormElement, name: string): string { return (form.elements.namedItem(name) as HTMLInputElement).value.trim(); }
function numberInput(form: HTMLFormElement, name: string): number { return Number((form.elements.namedItem(name) as HTMLInputElement).value); }
function checked(form: HTMLFormElement, name: string): boolean { return (form.elements.namedItem(name) as HTMLInputElement).checked; }
function setInput(form: HTMLFormElement, name: string, value: string): void { (form.elements.namedItem(name) as HTMLInputElement).value = value; }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
