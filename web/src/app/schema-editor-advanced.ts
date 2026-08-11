import type { SchemaMetadata, SchemaRule, SchemaRuleSet } from "../api/types";

export interface SchemaAdvancedSupport { metadata: boolean; ruleSet: boolean; normalize: boolean; }
export interface SchemaAdvancedValue { metadata?: SchemaMetadata; rule_set?: SchemaRuleSet; normalize?: boolean; }
export interface SchemaAdvancedEditor {
  collect(): SchemaAdvancedValue;
  onChange(listener: () => void): void;
}

export function createSchemaAdvancedEditor(host: HTMLElement, support: SchemaAdvancedSupport, initial: SchemaAdvancedValue): SchemaAdvancedEditor {
  const listeners: Array<() => void> = [];
  const properties = document.createElement("div");
  const tags = document.createElement("div");
  const sensitive = document.createElement("input");
  const rules = document.createElement("div");
  const normalize = document.createElement("input");
  normalize.type = "checkbox";
  normalize.dataset.schemaNormalize = "";

  if (support.metadata) buildMetadataFields(host, properties, tags, sensitive);
  if (support.ruleSet) buildRuleFields(host, rules);
  if (support.normalize) host.append(checkboxLabel(normalize, "Normalize schema before registration"));
  if (!support.metadata && !support.ruleSet && !support.normalize) {
    const notice = document.createElement("p");
    notice.className = "field-help";
    notice.textContent = "This endpoint does not advertise metadata, rule sets, or normalization. Advanced fields are hidden.";
    host.append(notice);
  }

  for (const [key, value] of Object.entries(initial.metadata?.properties ?? {})) addKeyValueRow(properties, "Property", key, value);
  for (const [entity, values] of Object.entries(initial.metadata?.tags ?? {})) addTagRow(tags, entity, values.join(", "));
  sensitive.value = (initial.metadata?.sensitive ?? []).join(", ");
  for (const rule of initial.rule_set?.migrationRules ?? []) addRuleCard(rules, "migration", rule);
  for (const rule of initial.rule_set?.domainRules ?? []) addRuleCard(rules, "domain", rule);
  normalize.checked = Boolean(initial.normalize);

  host.addEventListener("input", () => listeners.forEach((listener) => listener()));
  host.addEventListener("change", () => listeners.forEach((listener) => listener()));
  return {
    collect: () => collectAdvanced(support, properties, tags, sensitive, rules, normalize),
    onChange: (listener) => listeners.push(listener),
  };
}

function buildMetadataFields(host: HTMLElement, properties: HTMLElement, tags: HTMLElement, sensitive: HTMLInputElement): void {
  const fieldset = document.createElement("fieldset");
  fieldset.className = "schema-advanced-fieldset";
  const legend = document.createElement("legend"); legend.textContent = "Metadata";
  const propertiesTitle = sectionTitle("Properties", "Key/value properties stored with the schema version.");
  const addProperty = button("Add property"); addProperty.addEventListener("click", () => addKeyValueRow(properties, "Property"));
  const tagsTitle = sectionTitle("Tags", "Entity path and comma-separated tags.");
  const addTag = button("Add tag mapping"); addTag.addEventListener("click", () => addTagRow(tags));
  const sensitiveLabel = labeled("Sensitive property names", sensitive);
  sensitive.placeholder = "token, password";
  fieldset.append(legend, propertiesTitle, properties, addProperty, tagsTitle, tags, addTag, sensitiveLabel);
  host.append(fieldset);
}

function buildRuleFields(host: HTMLElement, rules: HTMLElement): void {
  const fieldset = document.createElement("fieldset");
  fieldset.className = "schema-advanced-fieldset";
  const legend = document.createElement("legend"); legend.textContent = "Rule sets";
  const help = document.createElement("p"); help.className = "field-help";
  help.textContent = "Configure migration or domain rules with named fields. Rule executor types depend on the selected endpoint.";
  const add = button("Add rule"); add.addEventListener("click", () => addRuleCard(rules, "domain"));
  fieldset.append(legend, help, rules, add); host.append(fieldset);
}

function addKeyValueRow(container: HTMLElement, title: string, key = "", value = ""): void {
  const row = document.createElement("div"); row.className = "schema-option-row";
  const keyInput = document.createElement("input"); keyInput.dataset.optionKey = ""; keyInput.value = key; keyInput.placeholder = `${title} name`;
  const valueInput = document.createElement("input"); valueInput.dataset.optionValue = ""; valueInput.value = value; valueInput.placeholder = `${title} value`;
  row.append(keyInput, valueInput, removeButton(row)); container.append(row);
}

function addTagRow(container: HTMLElement, entity = "", values = ""): void {
  const row = document.createElement("div"); row.className = "schema-option-row";
  const entityInput = document.createElement("input"); entityInput.dataset.tagEntity = ""; entityInput.value = entity; entityInput.placeholder = "Entity path";
  const valuesInput = document.createElement("input"); valuesInput.dataset.tagValues = ""; valuesInput.value = values; valuesInput.placeholder = "PII, private";
  row.append(entityInput, valuesInput, removeButton(row)); container.append(row);
}

function addRuleCard(container: HTMLElement, phase: "migration" | "domain", initial?: SchemaRule): void {
  const card = document.createElement("article"); card.className = "schema-rule-card";
  const heading = document.createElement("div"); heading.className = "schema-rule-heading";
  const title = document.createElement("strong"); title.textContent = "Schema rule"; heading.append(title, removeButton(card));
  const grid = document.createElement("div"); grid.className = "form-grid three-column";
  const phaseSelect = select(["domain", "migration"], phase); phaseSelect.dataset.rulePhase = "";
  const name = input("Rule name", initial?.name); name.dataset.ruleName = ""; name.required = true;
  const kind = select(["CONDITION", "TRANSFORM"], initial?.kind ?? "CONDITION"); kind.dataset.ruleKind = "";
  const mode = select(["WRITE", "READ", "WRITEREAD", "UPGRADE", "DOWNGRADE", "UPDOWN"], initial?.mode ?? "WRITE"); mode.dataset.ruleMode = "";
  const type = input("Executor type, for example CEL", initial?.type); type.dataset.ruleType = ""; type.required = true;
  const tags = input("Tags, comma-separated", initial?.tags?.join(", ")); tags.dataset.ruleTags = "";
  grid.append(labeled("Phase", phaseSelect), labeled("Name", name), labeled("Kind", kind), labeled("Mode", mode), labeled("Type", type), labeled("Tags", tags));
  const expression = textarea("Expression", initial?.expr); expression.dataset.ruleExpr = "";
  const params = textarea("Parameters (one name=value per line)", formatPairs(initial?.params)); params.dataset.ruleParams = "";
  const outcomes = document.createElement("div"); outcomes.className = "form-grid two-column";
  const success = input("On success", initial?.onSuccess); success.dataset.ruleSuccess = "";
  const failure = input("On failure", initial?.onFailure); failure.dataset.ruleFailure = "";
  outcomes.append(labeled("On success", success), labeled("On failure", failure));
  const disabled = document.createElement("input"); disabled.type = "checkbox"; disabled.checked = Boolean(initial?.disabled); disabled.dataset.ruleDisabled = "";
  card.append(heading, grid, labeled("Expression", expression), labeled("Parameters", params), outcomes, checkboxLabel(disabled, "Disabled"));
  container.append(card);
}

function collectAdvanced(support: SchemaAdvancedSupport, properties: HTMLElement, tags: HTMLElement, sensitive: HTMLInputElement, rules: HTMLElement, normalize: HTMLInputElement): SchemaAdvancedValue {
  const result: SchemaAdvancedValue = {};
  if (support.metadata) {
    const metadata: SchemaMetadata = { properties: collectPairs(properties), tags: collectTags(tags), sensitive: splitList(sensitive.value) };
    if (Object.keys(metadata.properties ?? {}).length || Object.keys(metadata.tags ?? {}).length || metadata.sensitive?.length) result.metadata = metadata;
  }
  if (support.ruleSet) {
    const ruleSet: SchemaRuleSet = { migrationRules: [], domainRules: [] };
    for (const card of rules.querySelectorAll<HTMLElement>(".schema-rule-card")) {
      const rule = collectRule(card);
      if (value<HTMLSelectElement>(card, "[data-rule-phase]") === "migration") ruleSet.migrationRules!.push(rule);
      else ruleSet.domainRules!.push(rule);
    }
    if (ruleSet.migrationRules!.length || ruleSet.domainRules!.length) result.rule_set = ruleSet;
  }
  if (support.normalize && normalize.checked) result.normalize = true;
  return result;
}

function collectRule(card: HTMLElement): SchemaRule {
  return {
    name: value<HTMLInputElement>(card, "[data-rule-name]").trim(), kind: value<HTMLSelectElement>(card, "[data-rule-kind]") as SchemaRule["kind"],
    mode: value<HTMLSelectElement>(card, "[data-rule-mode]") as SchemaRule["mode"], type: value<HTMLInputElement>(card, "[data-rule-type]").trim(),
    tags: splitList(value<HTMLInputElement>(card, "[data-rule-tags]")), params: parsePairs(value<HTMLTextAreaElement>(card, "[data-rule-params]")),
    expr: value<HTMLTextAreaElement>(card, "[data-rule-expr]").trim(), onSuccess: value<HTMLInputElement>(card, "[data-rule-success]").trim(),
    onFailure: value<HTMLInputElement>(card, "[data-rule-failure]").trim(), disabled: card.querySelector<HTMLInputElement>("[data-rule-disabled]")!.checked,
  };
}

function collectPairs(container: HTMLElement): Record<string, string> {
  const result: Record<string, string> = {};
  for (const row of container.querySelectorAll<HTMLElement>(".schema-option-row")) {
    const key = value<HTMLInputElement>(row, "[data-option-key]").trim(); if (key) result[key] = value<HTMLInputElement>(row, "[data-option-value]");
  }
  return result;
}
function collectTags(container: HTMLElement): Record<string, string[]> {
  const result: Record<string, string[]> = {};
  for (const row of container.querySelectorAll<HTMLElement>(".schema-option-row")) {
    const entity = value<HTMLInputElement>(row, "[data-tag-entity]").trim(); if (entity) result[entity] = splitList(value<HTMLInputElement>(row, "[data-tag-values]"));
  }
  return result;
}
function parsePairs(source: string): Record<string, string> {
  const result: Record<string, string> = {};
  for (const line of source.split("\n").map((item) => item.trim()).filter(Boolean)) {
    const separator = line.indexOf("="); if (separator <= 0) throw new Error(`Invalid parameter line: ${line}. Use name=value.`);
    result[line.slice(0, separator).trim()] = line.slice(separator + 1).trim();
  }
  return result;
}
function formatPairs(pairs?: Record<string, string>): string { return Object.entries(pairs ?? {}).map(([key, value]) => `${key}=${value}`).join("\n"); }
function splitList(source: string): string[] { return source.split(",").map((item) => item.trim()).filter(Boolean); }
function value<T extends HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement>(root: ParentNode, selector: string): string { return root.querySelector<T>(selector)!.value; }
function input(placeholder: string, initial = ""): HTMLInputElement { const element = document.createElement("input"); element.placeholder = placeholder; element.value = initial; return element; }
function textarea(placeholder: string, initial = ""): HTMLTextAreaElement { const element = document.createElement("textarea"); element.placeholder = placeholder; element.value = initial; element.rows = 2; return element; }
function select(values: string[], selected: string): HTMLSelectElement { const element = document.createElement("select"); for (const item of values) element.add(new Option(item, item, item === selected, item === selected)); return element; }
function labeled(text: string, control: HTMLElement): HTMLLabelElement { const label = document.createElement("label"); const span = document.createElement("span"); span.textContent = text; label.append(span, control); return label; }
function checkboxLabel(control: HTMLInputElement, text: string): HTMLLabelElement { const label = document.createElement("label"); label.className = "checkbox-row"; const span = document.createElement("span"); span.textContent = text; label.append(control, span); return label; }
function button(text: string): HTMLButtonElement { const element = document.createElement("button"); element.type = "button"; element.textContent = text; return element; }
function removeButton(target: HTMLElement): HTMLButtonElement { const element = button("Remove"); element.className = "danger"; element.addEventListener("click", () => target.remove()); return element; }
function sectionTitle(title: string, help: string): HTMLElement { const box = document.createElement("div"); box.className = "schema-option-title"; const strong = document.createElement("strong"); strong.textContent = title; const small = document.createElement("small"); small.textContent = help; box.append(strong, small); return box; }
