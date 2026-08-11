import type { KafkaConnectOffset, KafkaConnectOffsetField, KafkaConnectOffsetFieldType } from "../api/kafka-connect-types";

export interface KafkaConnectOffsetEditor {
  element: HTMLElement;
  read(): KafkaConnectOffset[];
}

const fieldTypes: KafkaConnectOffsetFieldType[] = ["string", "number", "boolean", "null", "json"];

export function createKafkaConnectOffsetEditor(initial: KafkaConnectOffset[]): KafkaConnectOffsetEditor {
  const element = document.createElement("div");
  element.className = "connect-offset-editor";
  let rows = cloneRows(initial.length ? initial : [emptyOffset()]);

  const render = (): void => {
    element.replaceChildren();
    rows.forEach((row, index) => element.append(renderOffsetRow(row, index, rows.length, rerender)));
    const add = document.createElement("button");
    add.type = "button";
    add.textContent = "Add offset";
    add.addEventListener("click", () => { sync(); rows.push(emptyOffset()); render(); });
    element.append(add);
  };
  const sync = (): void => { rows = readKafkaConnectOffsetRows(element); };
  const rerender = (): void => { sync(); render(); };
  render();
  return { element, read: () => readKafkaConnectOffsetRows(element) };
}

function renderOffsetRow(row: KafkaConnectOffset, index: number, count: number, rerender: () => void): HTMLElement {
  const card = document.createElement("section");
  card.className = "connect-offset-card";
  card.dataset.offsetRow = String(index);
  const header = document.createElement("header");
  const title = document.createElement("strong");
  title.textContent = `Offset ${index + 1}`;
  const remove = document.createElement("button");
  remove.type = "button";
  remove.className = "danger";
  remove.textContent = "Remove offset";
  remove.disabled = count === 1;
  remove.addEventListener("click", () => { card.remove(); rerender(); });
  header.append(title, remove);
  const columns = document.createElement("div");
  columns.className = "connect-offset-columns";
  columns.append(renderFieldSet("Partition", "partition", row.partition, rerender), renderFieldSet("Offset", "offset", row.offset, rerender));
  card.append(header, columns);
  return card;
}

function renderFieldSet(label: string, kind: "partition" | "offset", fields: KafkaConnectOffsetField[], rerender: () => void): HTMLElement {
  const fieldset = document.createElement("fieldset");
  fieldset.dataset.offsetFields = kind;
  const legend = document.createElement("legend");
  legend.textContent = `${label} fields`;
  fieldset.append(legend);
  fields.forEach((field) => fieldset.append(renderField(field, fields.length, rerender)));
  const add = document.createElement("button");
  add.type = "button";
  add.textContent = `Add ${label.toLowerCase()} field`;
  add.addEventListener("click", () => {
    fieldset.insertBefore(renderField(emptyField(), fields.length + 1, rerender), add);
    rerender();
  });
  fieldset.append(add);
  return fieldset;
}

function renderField(field: KafkaConnectOffsetField, count: number, rerender: () => void): HTMLElement {
  const row = document.createElement("div");
  row.className = "connect-offset-field";
  row.dataset.offsetField = "true";
  const name = document.createElement("input");
  name.dataset.fieldName = "true";
  name.value = field.name;
  name.required = true;
  name.maxLength = 256;
  name.placeholder = "Field name";
  name.setAttribute("aria-label", "Field name");
  const type = document.createElement("select");
  type.dataset.fieldType = "true";
  type.setAttribute("aria-label", "Field type");
  fieldTypes.forEach((candidate) => type.append(new Option(candidate, candidate, false, candidate === field.type)));
  const value = document.createElement("input");
  value.dataset.fieldValue = "true";
  value.value = field.value;
  value.maxLength = 65536;
  value.placeholder = field.type === "json" ? "JSON object or array" : "Value";
  value.setAttribute("aria-label", "Field value");
  value.disabled = field.type === "null";
  type.addEventListener("change", () => { value.disabled = type.value === "null"; if (value.disabled) value.value = ""; });
  const remove = document.createElement("button");
  remove.type = "button";
  remove.textContent = "×";
  remove.title = "Remove field";
  remove.setAttribute("aria-label", "Remove field");
  remove.disabled = count === 1;
  remove.addEventListener("click", () => { row.remove(); rerender(); });
  row.append(name, type, value, remove);
  return row;
}

function readKafkaConnectOffsetRows(element: HTMLElement): KafkaConnectOffset[] {
  return [...element.querySelectorAll<HTMLElement>("[data-offset-row]")].map(readOffsetRow);
}

function readOffsetRow(row: HTMLElement): KafkaConnectOffset {
  return {
    partition: readFields(row.querySelector<HTMLElement>('[data-offset-fields="partition"]')),
    offset: readFields(row.querySelector<HTMLElement>('[data-offset-fields="offset"]')),
  };
}

function readFields(fieldset: HTMLElement | null): KafkaConnectOffsetField[] {
  if (!fieldset) return [];
  return [...fieldset.querySelectorAll<HTMLElement>("[data-offset-field]")].map((row) => ({
    name: row.querySelector<HTMLInputElement>("[data-field-name]")?.value.trim() ?? "",
    type: (row.querySelector<HTMLSelectElement>("[data-field-type]")?.value ?? "string") as KafkaConnectOffsetFieldType,
    value: row.querySelector<HTMLInputElement>("[data-field-value]")?.value ?? "",
  }));
}

function emptyOffset(): KafkaConnectOffset { return { partition: [emptyField()], offset: [emptyField()] }; }
function emptyField(): KafkaConnectOffsetField { return { name: "", type: "string", value: "" }; }
function cloneRows(rows: KafkaConnectOffset[]): KafkaConnectOffset[] { return rows.map((row) => ({ partition: row.partition.map((field) => ({ ...field })), offset: row.offset.map((field) => ({ ...field })) })); }

export function formatKafkaConnectOffsets(rows: KafkaConnectOffset[]): string {
  const formatted = rows.map((row) => `  {\n    "partition": ${formatFields(row.partition, 4)},\n    "offset": ${formatFields(row.offset, 4)}\n  }`);
  return `[\n${formatted.join(",\n")}\n]`;
}

function formatFields(fields: KafkaConnectOffsetField[], indent: number): string {
  const padding = " ".repeat(indent + 2);
  const closing = " ".repeat(indent);
  return `{\n${fields.map((field) => `${padding}${JSON.stringify(field.name)}: ${formatValue(field)}`).join(",\n")}\n${closing}}`;
}

function formatValue(field: KafkaConnectOffsetField): string {
  if (field.type === "string") return JSON.stringify(field.value);
  if (field.type === "null") return "null";
  if (field.type === "boolean") return field.value === "true" ? "true" : "false";
  return field.value || (field.type === "json" ? "{}" : "0");
}
