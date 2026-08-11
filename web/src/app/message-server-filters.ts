import type { ReadMessagesParams } from "../api/client";

const storageKey = "kafkamenu.messages.server-filters.v1";

interface MessageServerFilters {
  key: string;
  header: string;
  headerValue: string;
  jsonField: "key" | "value";
  jsonPath: string;
  jsonValue: string;
}

const emptyFilters: MessageServerFilters = { key: "", header: "", headerValue: "", jsonField: "value", jsonPath: "", jsonValue: "" };
let filters = readFilters();
let control: HTMLButtonElement | null = null;

export function bindMessageServerFilters(refresh: () => void): void {
  if (control) return;
  const controls = document.querySelector<HTMLElement>("#message-read-controls");
  if (!controls) return;
  control = document.createElement("button"); control.type = "button";
  control.addEventListener("click", () => openFilterDialog(refresh));
  controls.append(control); renderMessageServerFilterControl();
}

export function renderMessageServerFilterControl(): void {
  if (!control) return;
  const active = hasFilters(filters);
  control.textContent = active ? "Server filters: active" : "Server filters";
  control.classList.toggle("primary", active);
}

export function messageServerFilterParams(): Partial<ReadMessagesParams> {
  return {
    filterKey: filters.key || undefined,
    filterHeader: filters.header || undefined,
    filterHeaderValue: filters.headerValue || undefined,
    filterJSONField: filters.jsonPath ? filters.jsonField : undefined,
    filterJSONPath: filters.jsonPath || undefined,
    filterJSONValue: filters.jsonPath ? filters.jsonValue : undefined,
  };
}

function openFilterDialog(refresh: () => void): void {
  const dialog = document.createElement("dialog"); dialog.className = "editor-dialog";
  dialog.setAttribute("aria-labelledby", "message-server-filter-title");
  dialog.innerHTML = `<form method="dialog" class="editor-form">
    <h2 id="message-server-filter-title">Server message filters</h2>
    <p class="field-help">Filters apply only to the bounded row/byte/time window requested from Kafka.</p>
    <label>Key contains<input data-field="key" maxlength="256"></label>
    <fieldset><legend>Header</legend><div class="form-grid"><label>Exact name<input data-field="header" maxlength="256"></label><label>Value contains<input data-field="header-value" maxlength="256"></label></div></fieldset>
    <fieldset><legend>JSON field</legend><div class="form-grid"><label>Payload<select data-field="json-field"><option value="value">Value</option><option value="key">Key</option></select></label><label>Dot path<input data-field="json-path" maxlength="256" placeholder="customer.address.city"></label><label>Value contains<input data-field="json-value" maxlength="256"></label></div></fieldset>
    <div class="form-error" data-field="error" aria-live="polite"></div>
    <div class="dialog-actions"><button type="button" data-action="clear">Clear</button><button type="button" data-action="cancel">Cancel</button><button type="submit" class="primary">Apply filters</button></div>
  </form>`;
  document.body.append(dialog);
  const field = (name: string) => required<HTMLInputElement | HTMLSelectElement>(dialog, `[data-field=${name}]`);
  field("key").value = filters.key; field("header").value = filters.header; field("header-value").value = filters.headerValue;
  field("json-field").value = filters.jsonField; field("json-path").value = filters.jsonPath; field("json-value").value = filters.jsonValue;
  required<HTMLButtonElement>(dialog, "[data-action=cancel]").addEventListener("click", () => dialog.close());
  required<HTMLButtonElement>(dialog, "[data-action=clear]").addEventListener("click", () => {
    filters = { ...emptyFilters }; writeFilters(); renderMessageServerFilterControl(); dialog.close(); refresh();
  });
  dialog.querySelector("form")?.addEventListener("submit", (event) => {
    event.preventDefault();
    const next: MessageServerFilters = {
      key: field("key").value.trim(), header: field("header").value.trim(), headerValue: field("header-value").value.trim(),
      jsonField: field("json-field").value === "key" ? "key" : "value", jsonPath: field("json-path").value.trim(), jsonValue: field("json-value").value.trim(),
    };
    const error = validateFilters(next);
    if (error) { required<HTMLElement>(dialog, "[data-field=error]").textContent = error; return; }
    filters = next; writeFilters(); renderMessageServerFilterControl(); dialog.close(); refresh();
  });
  dialog.addEventListener("close", () => dialog.remove(), { once: true }); dialog.showModal();
}

function validateFilters(value: MessageServerFilters): string {
  if (value.headerValue && !value.header) return "Header name is required with a header value";
  if (value.jsonValue && !value.jsonPath) return "JSON dot path is required with a JSON value";
  if (value.jsonPath && (value.jsonPath.split(".").some((part) => !part) || value.jsonPath.split(".").length > 16)) return "JSON path must contain 1 to 16 dot-separated fields or array indexes";
  return "";
}

function hasFilters(value: MessageServerFilters): boolean { return Boolean(value.key || value.header || value.jsonPath); }
function readFilters(): MessageServerFilters { try { return { ...emptyFilters, ...JSON.parse(localStorage.getItem(storageKey) ?? "{}") }; } catch { return { ...emptyFilters }; } }
function writeFilters(): void { localStorage.setItem(storageKey, JSON.stringify(filters)); }
function required<T extends Element>(root: ParentNode, selector: string): T { const value = root.querySelector<T>(selector); if (!value) throw new Error(`Missing ${selector}`); return value; }
