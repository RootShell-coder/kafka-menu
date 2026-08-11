import type { TopicConfigRow } from "../api/types";
import { elements } from "./dom";
import {
  compactTopicConfigChange,
  effectiveConfig,
  guidedTopicConfigKeys,
  isTopicOverride,
  parseAdditionalTopicConfigs,
  topicConfigDiff,
  type TopicConfigChange,
} from "./topic-config-model";

let currentEntries: TopicConfigRow[] = [];

export function resetTopicConfigWizard(entries: TopicConfigRow[] = []): void {
  currentEntries = entries;
  elements.topicConfigSet.value = "";
  elements.topicConfigCleanup.value = "";
  elements.topicConfigRetentionPreset.value = "";
  elements.topicConfigRetention.value = "";
  elements.topicConfigMinISR.value = "";
  elements.topicConfigSegmentBytes.value = "";
  elements.topicConfigCompression.value = "";
  elements.topicConfigDelete.value = "";
  populateCurrentOverrides();
  renderConfigHints();
  clearTopicConfigDiff();
}

export function readTopicConfigChange(replicationFactor: number, creating: boolean): TopicConfigChange {
  const set: Record<string, string> = {};
  addConfig(set, "cleanup.policy", elements.topicConfigCleanup.value);
  const retention = elements.topicConfigRetentionPreset.value === "custom"
    ? elements.topicConfigRetention.value.trim()
    : elements.topicConfigRetentionPreset.value;
  if (retention && (!Number.isSafeInteger(Number(retention)) || Number(retention) < -1)) {
    throw new Error("Retention must be -1 or a non-negative number of milliseconds");
  }
  addConfig(set, "retention.ms", retention);
  addPositiveConfig(set, "min.insync.replicas", elements.topicConfigMinISR.value);
  addPositiveConfig(set, "segment.bytes", elements.topicConfigSegmentBytes.value);
  addConfig(set, "compression.type", elements.topicConfigCompression.value);
  const completeSet = parseAdditionalTopicConfigs(elements.topicConfigSet.value, set);
  const minISR = Number(completeSet["min.insync.replicas"] ?? 0);
  if (minISR > replicationFactor) throw new Error(`Minimum in-sync replicas cannot exceed replication factor ${replicationFactor}`);
  const deleteKeys = selectedDeletes();
  for (const key of deleteKeys) delete completeSet[key];
  const change = { set: completeSet, delete: deleteKeys };
  return creating ? change : compactTopicConfigChange(change, currentEntries);
}

export function renderTopicConfigDiff(change: TopicConfigChange): void {
  const section = required("#topic-config-diff", HTMLElement);
  const list = required("#topic-config-diff-list", HTMLElement);
  list.replaceChildren();
  for (const row of topicConfigDiff(change, currentEntries)) {
    const dl = document.createElement("dl");
    dl.className = "details-list compact";
    const label = document.createElement("dt");
    label.textContent = row.kind === "remove" ? "Remove" : row.kind === "add" ? "Add override" : "Change";
    label.className = `diff-${row.kind}`;
    const value = document.createElement("dd");
    value.textContent = `${row.name}: ${row.before} → ${row.after}`;
    dl.append(label, value);
    list.append(dl);
  }
  section.hidden = false;
}

export function clearTopicConfigDiff(): void {
  required("#topic-config-diff", HTMLElement).hidden = true;
  required("#topic-config-diff-list", HTMLElement).replaceChildren();
}

function populateCurrentOverrides(): void {
  const overrides = currentEntries.filter((entry) => isTopicOverride(entry) && !entry.sensitive);
  const byName = new Map(overrides.map((entry) => [entry.name, entry.value ?? ""]));
  elements.topicConfigCleanup.value = byName.get("cleanup.policy") ?? "";
  setRetention(byName.get("retention.ms") ?? "");
  elements.topicConfigMinISR.value = byName.get("min.insync.replicas") ?? "";
  elements.topicConfigSegmentBytes.value = byName.get("segment.bytes") ?? "";
  elements.topicConfigCompression.value = byName.get("compression.type") ?? "";
  elements.topicConfigSet.value = overrides
    .filter((entry) => !guidedTopicConfigKeys.has(entry.name))
    .map((entry) => `${entry.name}=${entry.value ?? ""}`)
    .join("\n");
  renderOverrideChoices(overrides);
}

function renderOverrideChoices(overrides: TopicConfigRow[]): void {
  const list = required("#topic-config-override-list", HTMLElement);
  list.replaceChildren();
  if (overrides.length === 0) {
    list.textContent = "No removable topic overrides. All values are inherited.";
    return;
  }
  for (const entry of overrides.sort((left, right) => left.name.localeCompare(right.name))) {
    const label = document.createElement("label");
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.value = entry.name;
    checkbox.dataset.topicConfigDelete = "true";
    const text = document.createElement("span");
    const name = document.createElement("code");
    name.textContent = entry.name;
    text.append(name, document.createTextNode(` = ${entry.value ?? ""}`));
    label.append(checkbox, text);
    list.append(label);
  }
}

function renderConfigHints(): void {
  for (const hint of document.querySelectorAll<HTMLElement>("[data-topic-config-hint]")) {
    const entry = effectiveConfig(currentEntries, hint.dataset.topicConfigHint ?? "");
    hint.textContent = entry ? `${entry.default ? "Inherited" : "Topic override"}: ${entry.sensitive ? "sensitive" : entry.value ?? "empty"} (${entry.source})` : "No current value loaded";
  }
}

function selectedDeletes(): string[] {
  const names = [...document.querySelectorAll<HTMLInputElement>("[data-topic-config-delete]:checked")].map((input) => input.value);
  elements.topicConfigDelete.value = names.join(",");
  return names.sort();
}

function setRetention(value: string): void {
  const preset = [...elements.topicConfigRetentionPreset.options].some((option) => option.value === value && value !== "custom");
  elements.topicConfigRetentionPreset.value = value && !preset ? "custom" : value;
  elements.topicConfigRetention.value = value && !preset ? value : "";
}

function addConfig(target: Record<string, string>, name: string, value: string): void {
  const normalized = value.trim();
  if (normalized) target[name] = normalized;
}

function addPositiveConfig(target: Record<string, string>, name: string, value: string): void {
  const normalized = value.trim();
  if (!normalized) return;
  if (!Number.isSafeInteger(Number(normalized)) || Number(normalized) <= 0) throw new Error(`${name} must be a positive integer`);
  target[name] = normalized;
}

function required<T extends Element>(selector: string, type: { new(): T }): T {
  const element = document.querySelector(selector);
  if (!(element instanceof type)) throw new Error(`Required element ${selector} is missing`);
  return element;
}
