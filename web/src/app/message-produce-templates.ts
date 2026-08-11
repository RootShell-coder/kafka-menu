import { elements } from "./dom";

const storageKey = "kafkamenu.messages.produce-templates.v1";
const maxTemplates = 20;
const maxTemplateBytes = 1 << 20;

interface ProduceTemplate {
  name: string; mode: string; encoding: string; partition: string; timestamp: string;
  key: string; value: string; headers: string; batch: string;
  keySubject: string; keyVersion: string; valueSubject: string; valueVersion: string;
}

export function refreshProduceTemplates(): void {
  const selected = elements.messageProduceTemplate.value;
  elements.messageProduceTemplate.replaceChildren(new Option("No template", ""));
  for (const template of readTemplates()) elements.messageProduceTemplate.append(new Option(template.name, template.name));
  elements.messageProduceTemplate.value = selected;
  elements.messageProduceTemplateDelete.disabled = !elements.messageProduceTemplate.value;
}

export function saveProduceTemplate(onChange: () => void): void {
  const name = elements.messageProduceTemplateName.value.trim();
  if (!name) return showError("Template name is required");
  const templates = readTemplates().filter((template) => template.name !== name);
  templates.push(captureTemplate(name));
  templates.sort((a, b) => a.name.localeCompare(b.name));
  if (templates.length > maxTemplates) return showError(`At most ${maxTemplates} templates can be saved`);
  if (!writeTemplates(templates)) return;
  refreshProduceTemplates(); elements.messageProduceTemplate.value = name; onChange();
}

export function loadProduceTemplate(onChange: () => void): void {
  const template = readTemplates().find((item) => item.name === elements.messageProduceTemplate.value);
  if (!template) return showError("Select a template to load");
  elements.messageProduceTemplateName.value = template.name;
  elements.messageProduceMode.value = template.mode;
  elements.messageProduceEncoding.value = template.encoding;
  elements.messageProducePartition.value = template.partition;
  elements.messageProduceTimestamp.value = template.timestamp ?? "";
  elements.messageProduceKey.value = template.key; elements.messageProduceValue.value = template.value;
  elements.messageProduceHeaders.value = template.headers; elements.messageProduceBatch.value = template.batch;
  elements.messageProduceKeySubject.value = template.keySubject; elements.messageProduceKeyVersion.value = template.keyVersion;
  elements.messageProduceValueSubject.value = template.valueSubject; elements.messageProduceValueVersion.value = template.valueVersion;
  onChange();
}

export function deleteProduceTemplate(onChange: () => void): void {
  const name = elements.messageProduceTemplate.value;
  if (!name) return;
  if (!writeTemplates(readTemplates().filter((template) => template.name !== name))) return;
  elements.messageProduceTemplateName.value = ""; refreshProduceTemplates(); onChange();
}

function captureTemplate(name: string): ProduceTemplate {
  return {
    name, mode: elements.messageProduceMode.value, encoding: elements.messageProduceEncoding.value,
    partition: elements.messageProducePartition.value, timestamp: elements.messageProduceTimestamp.value, key: elements.messageProduceKey.value,
    value: elements.messageProduceValue.value, headers: elements.messageProduceHeaders.value,
    batch: elements.messageProduceBatch.value, keySubject: elements.messageProduceKeySubject.value,
    keyVersion: elements.messageProduceKeyVersion.value, valueSubject: elements.messageProduceValueSubject.value,
    valueVersion: elements.messageProduceValueVersion.value,
  };
}

function readTemplates(): ProduceTemplate[] {
  try {
    const value = JSON.parse(localStorage.getItem(storageKey) ?? "[]");
    return Array.isArray(value) ? value.filter(validTemplate).slice(0, maxTemplates) : [];
  } catch { return []; }
}

function validTemplate(value: unknown): value is ProduceTemplate {
  return Boolean(value && typeof value === "object" && typeof (value as ProduceTemplate).name === "string");
}

function writeTemplates(value: ProduceTemplate[]): boolean {
  const serialized = JSON.stringify(value);
  if (new TextEncoder().encode(serialized).byteLength > maxTemplateBytes) {
    showError("Produce templates exceed the 1 MiB browser limit"); return false;
  }
  try { localStorage.setItem(storageKey, serialized); return true; }
  catch { showError("Browser storage is unavailable; template was not saved"); return false; }
}

function showError(message: string): void { elements.messageProduceError.textContent = message; }
