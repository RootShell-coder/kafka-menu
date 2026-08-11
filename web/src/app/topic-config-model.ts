import type { TopicConfigRow } from "../api/types";

export interface TopicConfigChange {
  set: Record<string, string>;
  delete: string[];
}

export interface TopicConfigDiffRow {
  name: string;
  kind: "add" | "change" | "remove";
  before: string;
  after: string;
}

export const guidedTopicConfigKeys = new Set([
  "cleanup.policy",
  "retention.ms",
  "min.insync.replicas",
  "segment.bytes",
  "compression.type",
]);

export function parseAdditionalTopicConfigs(source: string, initial: Record<string, string>): Record<string, string> {
  const result = { ...initial };
  for (const [index, raw] of source.split(/\r?\n/).entries()) {
    const line = raw.trim();
    if (!line) continue;
    const separator = line.indexOf("=");
    if (separator <= 0) throw new Error(`Additional override line ${index + 1} must use name=value`);
    const key = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (!key || !value) throw new Error(`Additional override line ${index + 1} must have a non-empty name and value`);
    if (Object.hasOwn(result, key)) throw new Error(`${key} is configured more than once`);
    result[key] = value;
  }
  return result;
}

export function effectiveConfig(entries: TopicConfigRow[], name: string): TopicConfigRow | undefined {
  return entries.find((entry) => entry.name === name);
}

export function isTopicOverride(entry: TopicConfigRow): boolean {
  return !entry.default && !entry.readonly;
}

export function compactTopicConfigChange(change: TopicConfigChange, current: TopicConfigRow[]): TopicConfigChange {
  const set: Record<string, string> = {};
  for (const [name, value] of Object.entries(change.set)) {
    const existing = effectiveConfig(current, name);
    if (!existing || existing.default || existing.value !== value) set[name] = value;
  }
  return { set, delete: [...new Set(change.delete)].sort() };
}

export function topicConfigDiff(change: TopicConfigChange, current: TopicConfigRow[]): TopicConfigDiffRow[] {
  const rows: TopicConfigDiffRow[] = [];
  for (const [name, value] of Object.entries(change.set).sort(([left], [right]) => left.localeCompare(right))) {
    const existing = effectiveConfig(current, name);
    rows.push({
      name,
      kind: existing && !existing.default ? "change" : "add",
      before: configValue(existing),
      after: value,
    });
  }
  for (const name of change.delete) {
    const existing = effectiveConfig(current, name);
    rows.push({ name, kind: "remove", before: configValue(existing), after: "Inherited broker default" });
  }
  return rows;
}

function configValue(entry: TopicConfigRow | undefined): string {
  if (!entry) return "Not configured";
  if (entry.sensitive) return "Sensitive value";
  return entry.value ?? "Empty";
}
