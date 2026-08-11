import { loadSchemaSubjects, type ReadMessagesParams } from "../api/client";
import { state } from "./state";

const storageKey = "kafkamenu.messages.raw-avro-mappings.v1";
const subjectLimit = 500;

interface RawAvroMapping {
  cluster: string;
  pattern: string;
  keySubject: string;
  keyVersion: number;
  valueSubject: string;
  valueVersion: number;
}

let control: HTMLButtonElement | null = null;

export function bindRawAvroControl(refresh: () => void): void {
  if (control) return;
  const controls = document.querySelector<HTMLElement>("#message-read-controls");
  if (!controls) return;
  control = document.createElement("button");
  control.type = "button";
  control.addEventListener("click", () => void openRawAvroDialog(refresh));
  controls.append(control);
  renderRawAvroControl();
}

export function renderRawAvroControl(): void {
  if (!control) return;
  const mapping = matchingMapping(state.selectedMessageTopic ?? "");
  control.textContent = mapping ? "Raw Avro: active" : "Raw Avro mappings";
  control.classList.toggle("primary", Boolean(mapping));
  control.title = mapping ? `Matched ${mapping.pattern}` : "Configure topic patterns and Schema Registry Avro versions";
}

export function rawAvroReadParams(topic: string): Partial<ReadMessagesParams> {
  const mapping = matchingMapping(topic);
  if (!mapping) return {};
  return {
    rawAvroTopicPattern: mapping.pattern,
    rawKeySubject: mapping.keySubject || undefined,
    rawKeyVersion: mapping.keySubject ? mapping.keyVersion : undefined,
    rawValueSubject: mapping.valueSubject || undefined,
    rawValueVersion: mapping.valueSubject ? mapping.valueVersion : undefined,
  };
}

async function openRawAvroDialog(refresh: () => void): Promise<void> {
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog";
  dialog.setAttribute("aria-labelledby", "raw-avro-dialog-title");
  dialog.innerHTML = `<form method="dialog" class="editor-form">
    <h2 id="raw-avro-dialog-title">Raw Avro mappings</h2>
    <p class="field-help">Map a topic regular expression to Schema Registry subjects and exact versions. No server files are loaded.</p>
    <label>Existing mapping<select data-field="existing"><option value="">New mapping</option></select></label>
    <label>Topic pattern<input data-field="pattern" maxlength="256" placeholder="^orders\\."></label>
    <fieldset><legend>Key schema (optional)</legend><div class="form-grid">
      <label>Subject<input data-field="key-subject" list="raw-avro-subjects"></label>
      <label>Version<input data-field="key-version" type="number" min="1" value="1"></label>
    </div></fieldset>
    <fieldset><legend>Value schema (optional)</legend><div class="form-grid">
      <label>Subject<input data-field="value-subject" list="raw-avro-subjects"></label>
      <label>Version<input data-field="value-version" type="number" min="1" value="1"></label>
    </div></fieldset>
    <datalist id="raw-avro-subjects"></datalist>
    <div class="form-error" data-field="error" aria-live="polite"></div>
    <div class="dialog-actions"><button type="button" data-action="delete" class="danger">Delete mapping</button><button type="button" data-action="close">Close</button><button type="submit" class="primary">Save mapping</button></div>
  </form>`;
  document.body.append(dialog);
  const cluster = activeClusterID();
  let mappings = readMappings();
  const existing = required<HTMLSelectElement>(dialog, "[data-field=existing]");
  const pattern = required<HTMLInputElement>(dialog, "[data-field=pattern]");
  const keySubject = required<HTMLInputElement>(dialog, "[data-field=key-subject]");
  const keyVersion = required<HTMLInputElement>(dialog, "[data-field=key-version]");
  const valueSubject = required<HTMLInputElement>(dialog, "[data-field=value-subject]");
  const valueVersion = required<HTMLInputElement>(dialog, "[data-field=value-version]");
  const error = required<HTMLElement>(dialog, "[data-field=error]");
  const clusterMappings = () => mappings.filter((item) => item.cluster === cluster);
  const populateExisting = () => {
    existing.replaceChildren(new Option("New mapping", ""));
    clusterMappings().forEach((item, index) => existing.add(new Option(item.pattern, String(index))));
  };
  const populateForm = () => {
    const selected = existing.value === "" ? undefined : clusterMappings()[Number(existing.value)];
    pattern.value = selected?.pattern ?? "";
    keySubject.value = selected?.keySubject ?? "";
    keyVersion.value = String(selected?.keyVersion || 1);
    valueSubject.value = selected?.valueSubject ?? "";
    valueVersion.value = String(selected?.valueVersion || 1);
  };
  populateExisting();
  const matched = matchingMapping(state.selectedMessageTopic ?? "");
  if (matched) existing.value = String(clusterMappings().findIndex((item) => item.pattern === matched.pattern));
  populateForm();
  existing.addEventListener("change", populateForm);
  required<HTMLButtonElement>(dialog, "[data-action=close]").addEventListener("click", () => dialog.close());
  required<HTMLButtonElement>(dialog, "[data-action=delete]").addEventListener("click", () => {
    const selected = existing.value === "" ? undefined : clusterMappings()[Number(existing.value)];
    if (!selected) return;
    mappings = mappings.filter((item) => item !== selected);
    writeMappings(mappings); existing.value = ""; populateExisting(); populateForm(); renderRawAvroControl(); refresh();
  });
  dialog.querySelector("form")?.addEventListener("submit", (event) => {
    event.preventDefault();
    try {
      const next = validatedMapping(cluster, pattern.value, keySubject.value, keyVersion.value, valueSubject.value, valueVersion.value);
      const selected = existing.value === "" ? undefined : clusterMappings()[Number(existing.value)];
      if (selected) mappings[mappings.indexOf(selected)] = next; else mappings.push(next);
      writeMappings(mappings); renderRawAvroControl(); dialog.close(); refresh();
    } catch (cause) { error.textContent = cause instanceof Error ? cause.message : String(cause); }
  });
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  dialog.showModal();
  try {
    const response = await loadSchemaSubjects({ pageSize: subjectLimit, pageToken: "", filter: "", sort: "name", order: "asc" });
    const list = required<HTMLDataListElement>(dialog, "#raw-avro-subjects");
    for (const subject of response.subjects ?? []) list.append(new Option(subject.name, subject.name));
    if (response.error_message) error.textContent = response.error_message;
  } catch (cause) { error.textContent = cause instanceof Error ? cause.message : String(cause); }
}

function validatedMapping(cluster: string, pattern: string, keySubject: string, keyVersion: string, valueSubject: string, valueVersion: string): RawAvroMapping {
  pattern = pattern.trim(); keySubject = keySubject.trim(); valueSubject = valueSubject.trim();
  if (!pattern || pattern.length > 256) throw new Error("Topic pattern is required and limited to 256 characters");
  try { new RegExp(pattern); } catch { throw new Error("Topic pattern is not a valid regular expression"); }
  if (!keySubject && !valueSubject) throw new Error("Select a key or value schema subject");
  const key = Number.parseInt(keyVersion, 10); const value = Number.parseInt(valueVersion, 10);
  if ((keySubject && key < 1) || (valueSubject && value < 1)) throw new Error("Schema version must be positive");
  return { cluster, pattern, keySubject, keyVersion: keySubject ? key : 0, valueSubject, valueVersion: valueSubject ? value : 0 };
}

function matchingMapping(topic: string): RawAvroMapping | undefined {
  if (!topic) return undefined;
  return readMappings().find((item) => item.cluster === activeClusterID() && safeMatch(item.pattern, topic));
}

function safeMatch(pattern: string, topic: string): boolean { try { return new RegExp(pattern).test(topic); } catch { return false; } }
function activeClusterID(): string { return state.data?.active_cluster?.id ?? ""; }
function readMappings(): RawAvroMapping[] { try { const value = JSON.parse(localStorage.getItem(storageKey) ?? "[]"); return Array.isArray(value) ? value : []; } catch { return []; } }
function writeMappings(value: RawAvroMapping[]): void { localStorage.setItem(storageKey, JSON.stringify(value)); }
function required<T extends Element>(root: ParentNode, selector: string): T { const element = root.querySelector<T>(selector); if (!element) throw new Error(`Missing ${selector}`); return element; }
