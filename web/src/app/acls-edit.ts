import { applyDeleteACL, createACLs, previewDeleteACL } from "../api/client";
import type { ACLRow } from "../api/types";
import { hasCapability } from "./access";
import { aclKey } from "./acls";
import { elements } from "./dom";
import { dispatchACLsChanged } from "./events";
import { state } from "./state";

let deletePreviewToken = "";
let deleteConfirmation = "";
let createIdempotencyKey = "";
let deleteIdempotencyKey = "";

export function showACLCreateDialog(): void {
  elements.aclCreateBindings.replaceChildren();
  elements.aclCreateError.textContent = "";
  createIdempotencyKey = idempotencyKey();
  addACLBindingRow();
  renderCreateContext();
  elements.aclCreateDialog.showModal();
}

export function closeACLCreateDialog(): void { elements.aclCreateDialog.close(); }

export function addACLBindingRow(): void {
  if (elements.aclCreateBindings.childElementCount >= 100) {
    elements.aclCreateError.textContent = "A batch cannot exceed 100 bindings";
    return;
  }
  const row = document.createElement("div");
  row.className = "acl-binding-row";
  row.append(
    selectField("Resource type", "acl-resource-type", ["Topic", "Group", "Cluster", "TransactionalID", "DelegationToken"]),
    inputField("Resource name", "acl-resource-name"),
    selectField("Pattern", "acl-pattern-type", ["Literal", "Prefixed"]),
    inputField("Principal", "acl-principal", "User:app"),
    inputField("Host", "acl-host", "*"),
    selectField("Operation", "acl-operation", ["Read", "Write", "Create", "Delete", "Alter", "Describe", "ClusterAction", "DescribeConfigs", "AlterConfigs", "IdempotentWrite", "All"]),
    selectField("Permission", "acl-permission", ["Allow", "Deny"]),
  );
  const remove = document.createElement("button");
  remove.type = "button"; remove.className = "acl-remove"; remove.textContent = "×"; remove.title = "Remove ACL binding"; remove.setAttribute("aria-label", "Remove ACL binding");
  remove.addEventListener("click", () => { if (elements.aclCreateBindings.childElementCount > 1) { row.remove(); renderCreateContext(); } });
  row.append(remove);
  row.addEventListener("input", renderCreateContext);
  elements.aclCreateBindings.append(row);
  renderCreateContext();
}

export async function submitACLCreate(): Promise<boolean> {
  elements.aclCreateError.textContent = "";
  try {
    const bindings = createBindings();
    const result = await createACLs(bindings, createIdempotencyKey);
    if (result.status !== "succeeded") throw new Error(operationMessage(result));
    if (result.operation_id) elements.statusText.textContent = `ACL create operation ${result.operation_id}: ${result.status}`;
    closeACLCreateDialog();
    dispatchACLsChanged();
    return true;
  } catch (error) {
    elements.aclCreateError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

export function showACLDeleteDialog(): void {
  const selected = selectedACL();
  if (!selected) return;
  deletePreviewToken = "";
  deleteConfirmation = "";
  deleteIdempotencyKey = "";
  elements.aclDeleteConfirm.value = "";
  elements.aclDeleteError.textContent = "";
  elements.aclDeleteMatches.replaceChildren();
  elements.aclDeleteApply.disabled = true;
  elements.aclDeleteContext.replaceChildren();
  detail(elements.aclDeleteContext, "Cluster", state.data?.active_cluster.name ?? "-");
  detail(elements.aclDeleteContext, "Exact filter", aclDescription(selected));
  detail(elements.aclDeleteContext, "Capability", hasCapability("acl.delete") ? "Allowed" : "Denied");
  detail(elements.aclDeleteContext, "Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail(elements.aclDeleteContext, "Consequence", "Every ACL returned by Kafka for this exact filter will be deleted");
  elements.aclDeleteDialog.showModal();
}

export function closeACLDeleteDialog(): void { elements.aclDeleteDialog.close(); }

export async function previewSelectedACLDelete(): Promise<void> {
  const selected = selectedACL();
  if (!selected) return;
  elements.aclDeleteError.textContent = "";
  try {
    const response = await previewDeleteACL(selected);
    elements.aclDeleteMatches.replaceChildren();
    for (const match of response.matches) {
      const line = document.createElement("div"); line.textContent = aclDescription(match); elements.aclDeleteMatches.append(line);
    }
    if (!response.preview_token || response.matches.length === 0) {
      deletePreviewToken = ""; deleteConfirmation = ""; elements.aclDeleteApply.disabled = true;
      elements.aclDeleteError.textContent = "No ACLs match the exact filter";
      return;
    }
    deletePreviewToken = response.preview_token;
    deleteConfirmation = `DELETE ${response.matches.length} ACLS`;
    deleteIdempotencyKey = idempotencyKey();
    elements.aclDeleteError.textContent = `Type ${deleteConfirmation} to confirm`;
    updateACLDeleteConfirmation();
  } catch (error) {
    deletePreviewToken = ""; deleteIdempotencyKey = ""; elements.aclDeleteApply.disabled = true;
    elements.aclDeleteError.textContent = error instanceof Error ? error.message : String(error);
  }
}

export function updateACLDeleteConfirmation(): void {
  elements.aclDeleteApply.disabled = !deletePreviewToken || elements.aclDeleteConfirm.value !== deleteConfirmation;
}

export async function submitACLDelete(): Promise<boolean> {
  elements.aclDeleteError.textContent = "";
  try {
    if (!deletePreviewToken || elements.aclDeleteConfirm.value !== deleteConfirmation) throw new Error("Run preview and type the required confirmation");
    const response = await applyDeleteACL(deletePreviewToken, deleteConfirmation, deleteIdempotencyKey);
    if (response.result.status !== "succeeded") throw new Error(operationMessage(response.result));
    if (response.result.operation_id) elements.statusText.textContent = `ACL delete operation ${response.result.operation_id}: ${response.result.status}`;
    closeACLDeleteDialog(); dispatchACLsChanged(); return true;
  } catch (error) {
    elements.aclDeleteError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

function createBindings(): ACLRow[] {
  const bindings = Array.from(elements.aclCreateBindings.querySelectorAll<HTMLElement>(".acl-binding-row"), (row) => ({
    resource_type: fieldValue(row, ".acl-resource-type"), resource_name: fieldValue(row, ".acl-resource-name"),
    pattern_type: fieldValue(row, ".acl-pattern-type"), principal: fieldValue(row, ".acl-principal"), host: fieldValue(row, ".acl-host"),
    operation: fieldValue(row, ".acl-operation"), permission_type: fieldValue(row, ".acl-permission"),
  }));
  if (bindings.length < 1 || bindings.length > 100) throw new Error("Create between 1 and 100 ACL bindings");
  for (const binding of bindings) {
    if (!binding.resource_name || !binding.principal || !binding.host) throw new Error("Resource name, principal and host are required for every binding");
  }
  const keys = bindings.map(aclKey);
  if (new Set(keys).size !== keys.length) throw new Error("Duplicate ACL bindings are not allowed");
  return bindings;
}

function selectedACL(): ACLRow | null { return state.acls.find((acl) => aclKey(acl) === state.selectedACLKey) ?? null; }
function fieldValue(row: HTMLElement, selector: string): string { return (row.querySelector<HTMLInputElement | HTMLSelectElement>(selector)?.value ?? "").trim(); }

function inputField(labelText: string, className: string, placeholder = ""): HTMLLabelElement {
  const label = document.createElement("label"); label.textContent = labelText;
  const input = document.createElement("input"); input.className = className; input.placeholder = placeholder;
  label.append(input); return label;
}

function selectField(labelText: string, className: string, values: string[]): HTMLLabelElement {
  const label = document.createElement("label"); label.textContent = labelText;
  const select = document.createElement("select"); select.className = className;
  for (const value of values) { const option = document.createElement("option"); option.value = value; option.textContent = value; select.append(option); }
  label.append(select); return label;
}

function renderCreateContext(): void {
  createIdempotencyKey = idempotencyKey();
  elements.aclCreateContext.replaceChildren();
  detail(elements.aclCreateContext, "Cluster", state.data?.active_cluster.name ?? "-");
  detail(elements.aclCreateContext, "Bindings", String(elements.aclCreateBindings.childElementCount));
  detail(elements.aclCreateContext, "Capability", hasCapability("acl.create") ? "Allowed" : "Denied");
  detail(elements.aclCreateContext, "Cluster policy", state.data?.active_cluster.readonly ? "Read only" : "Writable");
  try {
    createBindings().forEach((binding, index) => detail(elements.aclCreateContext, `Binding ${index + 1}`, aclDescription(binding)));
  } catch {
    detail(elements.aclCreateContext, "Request", "Incomplete binding fields");
  }
  detail(elements.aclCreateContext, "Consequence", "Kafka authorization changes immediately for matching principals and resources");
}

function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }

function aclDescription(acl: ACLRow): string { return `${acl.permission_type} ${acl.principal} ${acl.operation} on ${acl.resource_type}:${acl.resource_name} (${acl.pattern_type}) from ${acl.host}`; }
function operationMessage(result: { status: string; targets: { error?: { message: string } }[] }): string { return result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${result.status}`; }
function detail(list: HTMLDListElement, label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; list.append(dt, dd); }
