import { createACLs, loadACLs } from "../api/client";
import type { ACLRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { dispatchACLsChanged } from "./events";
import { setStatus } from "./render";
import { chooseJSONFile, downloadJSON, transferFilename } from "./transfer";

const resourceTypes = new Set(["Topic", "Group", "Cluster", "TransactionalID", "DelegationToken"]);
const patternTypes = new Set(["Literal", "Prefixed"]);
const operations = new Set(["Read", "Write", "Create", "Delete", "Alter", "Describe", "ClusterAction", "DescribeConfigs", "AlterConfigs", "IdempotentWrite", "All"]);
const permissions = new Set(["Allow", "Deny"]);

export async function exportACLSettings(): Promise<void> {
  const acls = await loadAllACLs();
  downloadJSON(transferFilename("acls"), { format: "kafkamenu.acls", version: 1, acls });
  setStatus(`Exported ${acls.length} ACL bindings`);
}

export function chooseACLImport(): void {
  chooseJSONFile(importACLFile);
}

async function importACLFile(file: File): Promise<void> {
  let applied = 0;
  try {
    if (file.size > 5 * 1024 * 1024) throw new Error("ACL import file exceeds 5 MiB");
    const bindings = parseACLImport(await file.text());
    const confirmed = await confirmDangerAction({
      title: "Import ACLs",
      message: `Create ${bindings.length} ACL bindings from ${file.name}? Existing ACLs are not deleted. Kafka authorization changes immediately.`,
      confirmLabel: "Import",
    });
    if (!confirmed) return;
    for (let offset = 0; offset < bindings.length; offset += 100) {
      const batch = bindings.slice(offset, offset + 100);
      setStatus(`Importing ACLs ${offset + 1}-${offset + batch.length} of ${bindings.length}`);
      const result = await createACLs(batch, idempotencyKey());
      if (result.status !== "succeeded") throw new Error(operationError(result, `ACL batch ${offset + 1}-${offset + batch.length} ended in ${result.status}`));
      applied += batch.length;
    }
    setStatus(`Imported ${applied} ACL bindings`);
    dispatchACLsChanged();
  } catch (error) {
    setStatus(`ACL import failed after ${applied} applied: ${errorMessage(error)}`);
  }
}

async function loadAllACLs(): Promise<ACLRow[]> {
  const result: ACLRow[] = [];
  let pageToken = "";
  do {
    const page = await loadACLs({ pageSize: 100, pageToken, filter: "", sort: "resource", order: "asc" });
    if (page.error_message) throw new Error(page.error_message);
    result.push(...(page.acls ?? []));
    pageToken = page.next_page_token ?? "";
    if (result.length > 100000) throw new Error("ACL export exceeds the 100000 row safety limit");
  } while (pageToken);
  return result;
}

function parseACLImport(text: string): ACLRow[] {
  const parsed = JSON.parse(text) as { format?: unknown; version?: unknown; acls?: unknown };
  if (!parsed || parsed.format !== "kafkamenu.acls" || parsed.version !== 1 || !Array.isArray(parsed.acls) || parsed.acls.length === 0) {
    throw new Error("Expected a non-empty kafkamenu.acls version 1 document");
  }
  const rows = parsed.acls.map(validateACL);
  if (rows.length > 10000) throw new Error("ACL import exceeds the 10000 binding limit");
  const keys = rows.map((item) => JSON.stringify(item));
  if (new Set(keys).size !== keys.length) throw new Error("ACL import contains duplicate bindings");
  return rows;
}

function validateACL(value: unknown, index: number): ACLRow {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`ACL ${index + 1} must be an object`);
  const row = value as Record<string, unknown>;
  const result = {
    resource_type: stringField(row, "resource_type", index), resource_name: stringField(row, "resource_name", index),
    pattern_type: stringField(row, "pattern_type", index), principal: stringField(row, "principal", index),
    host: stringField(row, "host", index), operation: stringField(row, "operation", index), permission_type: stringField(row, "permission_type", index),
  };
  if (!resourceTypes.has(result.resource_type)) throw new Error(`ACL ${index + 1} has unsupported resource_type`);
  if (!patternTypes.has(result.pattern_type)) throw new Error(`ACL ${index + 1} has unsupported pattern_type`);
  if (!operations.has(result.operation)) throw new Error(`ACL ${index + 1} has unsupported operation`);
  if (!permissions.has(result.permission_type)) throw new Error(`ACL ${index + 1} has unsupported permission_type`);
  return result;
}

function stringField(row: Record<string, unknown>, name: string, index: number): string {
  const value = typeof row[name] === "string" ? row[name].trim() : "";
  if (!value) throw new Error(`ACL ${index + 1} requires ${name}`);
  return value;
}

function operationError(result: { targets: Array<{ error?: { message: string } }> }, fallback: string): string { return result.targets.find((item) => item.error)?.error?.message ?? fallback; }
function idempotencyKey(): string { return globalThis.crypto.randomUUID(); }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
