import { alterClientQuota, loadQuotas } from "../api/client";
import type { AlterClientQuotaRequest, ClientQuotaEntityComponent, QuotaRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { dispatchQuotasChanged } from "./events";
import { setStatus } from "./render";
import { chooseJSONFile, downloadJSON, transferFilename } from "./transfer";

const componentTypes = new Set(["user", "client-id", "ip"]);
const matches = new Set(["exact", "default"]);

export async function exportQuotaSettings(): Promise<void> {
  const quotas = await loadAllQuotas();
  downloadJSON(transferFilename("quotas"), { format: "kafkamenu.quotas", version: 1, quotas });
  setStatus(`Exported ${quotas.length} quota entries`);
}

export function chooseQuotaImport(): void {
  chooseJSONFile(importQuotaFile);
}

async function importQuotaFile(file: File): Promise<void> {
  let applied = 0;
  try {
    if (file.size > 5 * 1024 * 1024) throw new Error("Quota import file exceeds 5 MiB");
    const quotas = parseQuotaImport(await file.text());
    const confirmed = await confirmDangerAction({
      title: "Import quotas",
      message: `Create or update ${quotas.length} quota entries from ${file.name}? Existing entries absent from the file are not deleted.`,
      confirmLabel: "Import",
    });
    if (!confirmed) return;
    for (let index = 0; index < quotas.length; index += 1) {
      const request = quotaRequest(quotas[index], true);
      setStatus(`Validating quota ${index + 1} of ${quotas.length}`);
      const preview = await alterClientQuota(request);
      if (preview.status !== "previewed") throw new Error(operationError(preview, `Quota ${index + 1} preview ended in ${preview.status}`));
    }
    for (let index = 0; index < quotas.length; index += 1) {
      setStatus(`Importing quota ${index + 1} of ${quotas.length}`);
      const result = await alterClientQuota(quotaRequest(quotas[index], false), idempotencyKey());
      if (result.status !== "succeeded") throw new Error(operationError(result, `Quota ${index + 1} ended in ${result.status}`));
      applied += 1;
    }
    setStatus(`Imported ${quotas.length} quota entries`);
    dispatchQuotasChanged();
  } catch (error) {
    setStatus(`Quota import failed after ${applied} applied: ${errorMessage(error)}`);
  }
}

async function loadAllQuotas(): Promise<QuotaRow[]> {
  const result: QuotaRow[] = [];
  let pageToken = "";
  do {
    const page = await loadQuotas({ pageSize: 100, pageToken, filter: "", sort: "entity", order: "asc" });
    if (page.error_message) throw new Error(page.error_message);
    result.push(...(page.quotas ?? []));
    pageToken = page.next_page_token ?? "";
    if (result.length > 100000) throw new Error("Quota export exceeds the 100000 row safety limit");
  } while (pageToken);
  return result;
}

function parseQuotaImport(text: string): QuotaRow[] {
  const parsed = JSON.parse(text) as { format?: unknown; version?: unknown; quotas?: unknown };
  if (!parsed || parsed.format !== "kafkamenu.quotas" || parsed.version !== 1 || !Array.isArray(parsed.quotas) || parsed.quotas.length === 0) {
    throw new Error("Expected a non-empty kafkamenu.quotas version 1 document");
  }
  const rows = parsed.quotas.map(validateQuota);
  if (rows.length > 10000) throw new Error("Quota import exceeds the 10000 entry limit");
  const keys = rows.map((item) => `${JSON.stringify(item.components)}\u0000${item.config_key}`);
  if (new Set(keys).size !== keys.length) throw new Error("Quota import contains duplicate entity/config entries");
  return rows;
}

function validateQuota(value: unknown, index: number): QuotaRow {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`Quota ${index + 1} must be an object`);
  const row = value as Record<string, unknown>;
  if (!Array.isArray(row.components) || row.components.length < 1 || row.components.length > 2) throw new Error(`Quota ${index + 1} requires one or two entity components`);
  const components = row.components.map((item, componentIndex) => validateComponent(item, index, componentIndex)).sort((left, right) => left.type.localeCompare(right.type));
  const types = components.map((item) => item.type);
  if (new Set(types).size !== types.length) throw new Error(`Quota ${index + 1} contains duplicate component types`);
  if (components.length === 2 && !(types.includes("user") && types.includes("client-id"))) throw new Error(`Quota ${index + 1} supports only user plus client-id as a composite entity`);
  const configKey = typeof row.config_key === "string" ? row.config_key.trim() : "";
  const numericValue = typeof row.value === "number" ? row.value : Number.NaN;
  if (!configKey) throw new Error(`Quota ${index + 1} requires config_key`);
  if (!Number.isFinite(numericValue) || numericValue <= 0) throw new Error(`Quota ${index + 1} value must be greater than zero`);
  return { entity: entityLabel(components), components, config_key: configKey, value: numericValue };
}

function validateComponent(value: unknown, quotaIndex: number, componentIndex: number): ClientQuotaEntityComponent {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`Quota ${quotaIndex + 1} component ${componentIndex + 1} must be an object`);
  const row = value as Record<string, unknown>;
  const type = row.type as ClientQuotaEntityComponent["type"];
  const match = row.match as ClientQuotaEntityComponent["match"];
  const name = typeof row.name === "string" ? row.name.trim() : "";
  if (!componentTypes.has(type) || !matches.has(match)) throw new Error(`Quota ${quotaIndex + 1} component ${componentIndex + 1} has unsupported type or match`);
  if (match === "exact" && !name) throw new Error(`Quota ${quotaIndex + 1} exact component requires name`);
  if (match === "default" && name) throw new Error(`Quota ${quotaIndex + 1} default component must not contain name`);
  return { type, match, ...(match === "exact" ? { name } : {}) };
}

function quotaRequest(quota: QuotaRow, validateOnly: boolean): AlterClientQuotaRequest { return { entity: quota.components, config_key: quota.config_key, value: quota.value, remove: false, validate_only: validateOnly }; }
function entityLabel(components: ClientQuotaEntityComponent[]): string { return components.map((item) => `${item.type}=${item.match === "default" ? "<default>" : item.name}`).sort().join(", "); }
function operationError(result: { targets: Array<{ error?: { message: string } }> }, fallback: string): string { return result.targets.find((item) => item.error)?.error?.message ?? fallback; }
function idempotencyKey(): string { return globalThis.crypto.randomUUID(); }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
