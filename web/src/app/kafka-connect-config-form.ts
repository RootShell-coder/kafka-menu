import { validateKafkaConnector } from "../api/client";
import type { KafkaConnectConfigDefinition, KafkaConnectPluginRow, KafkaConnectValidation } from "../api/types";
import { appendConnectorDocumentation, connectorDocumentationText } from "./kafka-connect-documentation";

const standardKeys = new Set(["connector.class", "tasks.max"]);

export function configEditorHTML(plugins: KafkaConnectPluginRow[]): string {
  const options = plugins.map((plugin) => `<option value="${escapeHTML(plugin.class)}">${escapeHTML(plugin.class)} · ${escapeHTML(plugin.type)} · ${escapeHTML(plugin.version)}</option>`).join("");
  return `<section class="connect-config-section">
    <div class="editor-grid">
      <label><span>Connector plugin</span><select name="plugin" data-config-key="connector.class" required><option value="">Select a plugin</option>${options}</select></label>
      <label><span>Maximum tasks</span><input name="tasks-max" data-config-key="tasks.max" type="number" min="1" step="1" value="1" required></label>
    </div>
    <p class="form-note">Select a plugin to load its supported configuration fields from Kafka Connect.</p>
    <div class="connect-definition-fields" data-definitions><p class="empty-note">Plugin-specific fields will appear here.</p></div>
    <fieldset class="connect-properties"><legend>Additional properties</legend><div data-properties></div><button type="button" data-add-property>Add property</button></fieldset>
    <details class="connect-json-import"><summary>Advanced: import or export JSON</summary><p>JSON populates visible fields. Export omits password, token, secret, credential and JAAS values.</p><textarea name="json-import" rows="8" spellcheck="false" placeholder='{"topics":"orders","key.converter":"org.apache.kafka.connect.storage.StringConverter"}'></textarea><button type="button" data-import-json>Import into form</button> <button type="button" data-export-json>Export sanitized JSON</button></details>
  </section>`;
}

export function bindConfigEditor(form: HTMLFormElement, report: (message: string) => void): void {
  const plugin = field<HTMLSelectElement>(form, "plugin");
  form.querySelector<HTMLButtonElement>("[data-add-property]")?.addEventListener("click", () => addPropertyRow(form));
  form.querySelector<HTMLButtonElement>("[data-import-json]")?.addEventListener("click", async () => {
    try { await importJSON(form, report); report("JSON imported into visible fields"); } catch (error) { report(message(error)); }
  });
  form.querySelector<HTMLButtonElement>("[data-export-json]")?.addEventListener("click", () => {
    try { exportJSON(form); report("Sanitized JSON exported; write-only values were omitted"); } catch (error) { report(message(error)); }
  });
  plugin.addEventListener("change", () => void loadDefinitions(form, report));
  if (plugin.value) void loadDefinitions(form, report);
}

export function readConnectorConfig(form: HTMLFormElement): Record<string, string> {
  const result: Record<string, string> = {};
  for (const control of form.querySelectorAll<HTMLInputElement | HTMLSelectElement>("[data-config-key]")) {
    const key = control.dataset.configKey?.trim() ?? "";
    const value = control.value.trim();
    if (key && value !== "") result[key] = value;
  }
  for (const row of form.querySelectorAll<HTMLElement>("[data-property-row]")) {
    const key = row.querySelector<HTMLInputElement>("[data-property-key]")?.value.trim() ?? "";
    const value = row.querySelector<HTMLInputElement>("[data-property-value]")?.value ?? "";
    if (!key && !value) continue;
    if (!key) throw new Error("Every additional property requires a key");
    if (standardKeys.has(key) || key in result) throw new Error(`Configuration property ${key} is duplicated`);
    result[key] = value;
  }
  if (!result["connector.class"]) throw new Error("Select a connector plugin");
  if (!result["tasks.max"]) throw new Error("Maximum tasks is required");
  return result;
}

export function showValidation(form: HTMLFormElement, validation: KafkaConnectValidation): string {
  form.querySelectorAll<HTMLElement>("[data-field-error]").forEach((node) => { node.textContent = ""; });
  for (const [key, errors] of Object.entries(validation.errors)) {
    const control = [...form.querySelectorAll<HTMLElement>("[data-config-key]")].find((item) => item.dataset.configKey === key);
    const target = control?.closest(".connect-field-card")?.querySelector<HTMLElement>("[data-field-error]")
      ?? control?.closest("label")?.querySelector<HTMLElement>("[data-field-error]");
    if (target) target.textContent = errors.join("; ");
  }
  return validation.error_count ? `${validation.error_count} configuration problem${validation.error_count === 1 ? "" : "s"}. Review the highlighted fields.` : "Configuration is valid";
}

async function loadDefinitions(form: HTMLFormElement, report: (message: string) => void): Promise<void> {
  const plugin = field<HTMLSelectElement>(form, "plugin").value.trim();
  const container = form.querySelector<HTMLElement>("[data-definitions]")!;
  if (!plugin) { container.innerHTML = '<p class="empty-note">Plugin-specific fields will appear here.</p>'; return; }
  container.innerHTML = '<p class="empty-note">Loading plugin fields…</p>';
  try {
    const validation = await validateKafkaConnector(plugin, { "connector.class": plugin, "tasks.max": field<HTMLInputElement>(form, "tasks-max").value || "1" });
    renderDefinitions(container, validation.definitions ?? []);
    report("");
  } catch (error) {
    container.innerHTML = '<p class="empty-note">Plugin fields could not be loaded. Add required properties manually below.</p>';
    report(message(error));
  }
}

function renderDefinitions(container: HTMLElement, definitions: KafkaConnectConfigDefinition[]): void {
  const visible = definitions.filter((definition) => !standardKeys.has(definition.name)).slice(0, 300);
  container.replaceChildren();
  if (!visible.length) { container.innerHTML = '<p class="empty-note">This plugin reported no additional fields.</p>'; return; }
  const search = document.createElement("input");
  search.type = "search";
  search.placeholder = "Filter plugin fields";
  search.setAttribute("aria-label", "Filter plugin fields");
  container.append(search);
  const groups = new Map<string, KafkaConnectConfigDefinition[]>();
  for (const definition of visible) {
    const group = definition.group?.trim() || "Plugin configuration";
    groups.set(group, [...(groups.get(group) ?? []), definition]);
  }
  for (const [name, items] of groups) {
    const details = document.createElement("details");
    details.className = "connect-field-group";
    details.open = items.some((item) => item.required);
    details.dataset.searchText = `${name} ${items.map((item) => `${item.name} ${item.display_name ?? ""} ${connectorDocumentationText(item.documentation ?? "")}`).join(" ")}`.toLowerCase();
    const summary = document.createElement("summary");
    summary.textContent = `${name} (${items.length})`;
    const fieldset = document.createElement("fieldset");
    const grid = document.createElement("div");
    grid.className = "connect-field-grid";
    items.forEach((definition) => grid.append(configField(definition)));
    fieldset.append(grid);
    details.append(summary, fieldset);
    container.append(details);
  }
  search.addEventListener("input", () => {
    const query = search.value.trim().toLowerCase();
    container.querySelectorAll<HTMLDetailsElement>(".connect-field-group").forEach((details) => {
      const matches = !query || (details.dataset.searchText ?? "").includes(query);
      details.hidden = !matches;
      if (query && matches) details.open = true;
    });
  });
}

function configField(definition: KafkaConnectConfigDefinition): HTMLElement {
  const card = document.createElement("article");
  card.className = "connect-field-card";
  const label = document.createElement("label");
  const heading = document.createElement("span");
  heading.textContent = `${definition.display_name?.trim() || definition.name}${definition.required ? " *" : ""}`;
  let control: HTMLInputElement | HTMLSelectElement;
  if (definition.type.toUpperCase() === "BOOLEAN") {
    const select = document.createElement("select");
    select.append(new Option("Use plugin default", ""), new Option("True", "true"), new Option("False", "false"));
    control = select;
  } else {
    const input = document.createElement("input");
    input.type = ["INT", "LONG", "SHORT", "DOUBLE"].includes(definition.type.toUpperCase()) ? "number" : definition.type.toUpperCase() === "PASSWORD" ? "password" : "text";
    input.autocomplete = "off";
    control = input;
  }
  control.dataset.configKey = definition.name;
  if (definition.type.toUpperCase() === "PASSWORD") control.dataset.writeOnly = "true";
  control.required = definition.required;
  control.setAttribute("aria-label", definition.name);
  label.append(heading, control);
  const meta = document.createElement("div");
  meta.className = "connect-field-meta";
  const key = document.createElement("code");
  key.textContent = definition.name;
  key.title = definition.name;
  const type = document.createElement("span");
  type.textContent = definition.type || "STRING";
  const importance = document.createElement("span");
  importance.textContent = definition.importance || "OPTIONAL";
  meta.append(key, type, importance);
  const documentation = definition.documentation?.trim() ?? "";
  let help: HTMLDetailsElement | undefined;
  if (documentation) {
    help = document.createElement("details");
    help.className = "connect-field-help";
    const summary = document.createElement("summary");
    summary.textContent = "Description";
    const content = document.createElement("div");
    content.className = "connect-field-help-content";
    appendConnectorDocumentation(content, documentation);
    help.append(summary, content);
  }
  const error = document.createElement("small");
  error.className = "field-error";
  error.dataset.fieldError = "";
  card.append(label, meta);
  if (help) card.append(help);
  card.append(error);
  return card;
}

function addPropertyRow(form: HTMLFormElement, key = "", value = ""): void {
  const host = form.querySelector<HTMLElement>("[data-properties]")!;
  const row = document.createElement("div");
  row.className = "connect-property-row";
  row.dataset.propertyRow = "";
  const keyInput = document.createElement("input"); keyInput.placeholder = "property.name"; keyInput.value = key; keyInput.dataset.propertyKey = "";
  const valueInput = document.createElement("input"); valueInput.placeholder = "Value"; valueInput.value = value; valueInput.dataset.propertyValue = ""; valueInput.autocomplete = "off";
  const remove = document.createElement("button"); remove.type = "button"; remove.textContent = "Remove"; remove.onclick = () => row.remove();
  row.append(keyInput, valueInput, remove);
  host.append(row);
}

async function importJSON(form: HTMLFormElement, report: (message: string) => void): Promise<void> {
  const parsed: unknown = JSON.parse(field<HTMLTextAreaElement>(form, "json-import").value);
  if (!parsed || Array.isArray(parsed) || typeof parsed !== "object") throw new Error("Imported JSON must be an object");
  const entries = Object.entries(parsed);
  for (const [key, item] of entries) {
    if (typeof item !== "string" && typeof item !== "number" && typeof item !== "boolean") throw new Error(`${key} must be a string, number or boolean`);
    if (standardKeys.has(key)) {
      const control = [...form.querySelectorAll<HTMLInputElement | HTMLSelectElement>("[data-config-key]")].find((candidate) => candidate.dataset.configKey === key);
      if (control) {
        control.value = String(item);
        if (key === "connector.class" && control instanceof HTMLSelectElement && !control.value) control.add(new Option(String(item), String(item), true, true));
      }
    }
  }
  await loadDefinitions(form, report);
  form.querySelector<HTMLElement>("[data-properties]")!.replaceChildren();
  for (const [key, item] of entries) {
    const value = String(item);
    const control = [...form.querySelectorAll<HTMLInputElement | HTMLSelectElement>("[data-config-key]")].find((candidate) => candidate.dataset.configKey === key);
    if (control) control.value = value; else addPropertyRow(form, key, value);
  }
}

function exportJSON(form: HTMLFormElement): void {
  const config = readConnectorConfig(form);
  const safe: Record<string, string> = {};
  for (const [key, value] of Object.entries(config)) {
    const control = [...form.querySelectorAll<HTMLInputElement | HTMLSelectElement>("[data-config-key]")].find((candidate) => candidate.dataset.configKey === key);
    if (control?.dataset.writeOnly === "true" || sensitiveConfigKey(key)) continue;
    safe[key] = value;
  }
  field<HTMLTextAreaElement>(form, "json-import").value = JSON.stringify(safe, null, 2);
}

function sensitiveConfigKey(key: string): boolean {
  return /(?:password|passwd|secret|token|credential|jaas)/i.test(key);
}

function field<T extends HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement>(form: HTMLFormElement, name: string): T { return form.elements.namedItem(name) as T; }
function message(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function escapeHTML(value: string): string { const node = document.createElement("span"); node.textContent = value; return node.innerHTML; }
