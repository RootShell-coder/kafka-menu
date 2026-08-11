import { alterClientQuota } from "../api/client";
import type { AlterClientQuotaRequest, ClientQuotaEntityComponent, OperationResponse, QuotaRow } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchQuotasChanged } from "./events";
import { clearFormFeedback, showFormError, showFormSuccess } from "./form-feedback";
import { quotaKey } from "./quotas";
import { state } from "./state";

export type QuotaMutationMode = "create" | "edit" | "delete";
let mode: QuotaMutationMode = "create";
let previewSignature = "";
let applyIdempotencyKey = "";

export function showQuotaMutationDialog(nextMode: QuotaMutationMode): void {
  mode = nextMode;
  const selected = selectedQuota();
  if (mode !== "create" && !selected) return;
  elements.quotaMutationTitle.textContent = mode === "create" ? "Create client quota" : mode === "edit" ? "Edit client quota" : "Delete client quota";
  populateEntity(selected);
  elements.quotaConfigKey.value = selected?.config_key ?? "producer_byte_rate";
  elements.quotaValue.value = selected ? String(selected.value) : "";
  elements.quotaMutationConfirm.value = "";
  clearFormFeedback(elements.quotaMutationError);
  const locked = mode !== "create";
  for (const element of [elements.quotaEntityKind, elements.quotaFirstMatch, elements.quotaFirstName, elements.quotaSecondMatch, elements.quotaSecondName, elements.quotaConfigKey]) element.disabled = locked;
  elements.quotaValueField.hidden = mode === "delete";
  elements.quotaMutationApply.classList.toggle("danger", mode === "delete");
  updateQuotaEntityFields();
  invalidateQuotaPreview();
  elements.quotaMutationDialog.showModal();
}

export function closeQuotaMutationDialog(): void { elements.quotaMutationDialog.close(); }

export function updateQuotaEntityFields(): void {
  const composite = elements.quotaEntityKind.value === "user-client-id";
  elements.quotaSecondMatchField.hidden = !composite;
  elements.quotaSecondNameField.hidden = !composite;
  elements.quotaFirstName.disabled = mode !== "create" || elements.quotaFirstMatch.value === "default";
  elements.quotaSecondName.disabled = mode !== "create" || elements.quotaSecondMatch.value === "default";
  if (elements.quotaFirstMatch.value === "default") elements.quotaFirstName.value = "";
  if (elements.quotaSecondMatch.value === "default") elements.quotaSecondName.value = "";
  invalidateQuotaPreview();
}

export function invalidateQuotaPreview(): void {
  previewSignature = "";
  applyIdempotencyKey = "";
  elements.quotaMutationApply.disabled = true;
  renderContext();
}

export function updateQuotaConfirmation(): void {
  elements.quotaMutationApply.disabled = !previewSignature || elements.quotaMutationConfirm.value !== entityLabel(entityComponents());
}

export async function previewQuotaMutation(): Promise<void> {
  clearFormFeedback(elements.quotaMutationError);
  try {
    const result = await alterClientQuota(mutationRequest(true));
    if (result.status !== "previewed") throw new Error(operationMessage(result));
    previewSignature = requestSignature();
    applyIdempotencyKey = idempotencyKey();
    showFormSuccess(elements.quotaMutationError, "Preview accepted by Kafka");
    updateQuotaConfirmation();
  } catch (error) {
    invalidateQuotaPreview();
    showFormError(elements.quotaMutationError, error instanceof Error ? error.message : String(error));
  }
}

export async function applyQuotaMutation(): Promise<boolean> {
  clearFormFeedback(elements.quotaMutationError);
  try {
    if (elements.quotaMutationConfirm.value !== entityLabel(entityComponents())) throw new Error("Type the exact entity label to confirm");
    if (previewSignature !== requestSignature()) throw new Error("Run preview again after changing the request");
    const result = await alterClientQuota(mutationRequest(false), applyIdempotencyKey);
    if (result.status !== "succeeded") throw new Error(operationMessage(result));
    if (result.operation_id) elements.statusText.textContent = `Quota operation ${result.operation_id}: ${result.status}`;
    closeQuotaMutationDialog(); dispatchQuotasChanged(); return true;
  } catch (error) {
    showFormError(elements.quotaMutationError, error instanceof Error ? error.message : String(error));
    return false;
  }
}

function mutationRequest(validateOnly: boolean): AlterClientQuotaRequest {
  const remove = mode === "delete";
  const value = remove ? 0 : Number(elements.quotaValue.value);
  if (!remove && (!Number.isFinite(value) || value <= 0)) throw new Error("Quota value must be greater than zero");
  return { entity: entityComponents(), config_key: elements.quotaConfigKey.value, value, remove, validate_only: validateOnly };
}

function entityComponents(): ClientQuotaEntityComponent[] {
  if (mode !== "create") {
    const selected = selectedQuota();
    if (!selected) throw new Error("Selected quota changed; reopen the dialog");
    return selected.components;
  }
  const kind = elements.quotaEntityKind.value;
  const firstType = kind === "user-client-id" ? "user" : kind as "user" | "client-id" | "ip";
  const components: ClientQuotaEntityComponent[] = [component(firstType, elements.quotaFirstMatch.value, elements.quotaFirstName.value)];
  if (kind === "user-client-id") components.push(component("client-id", elements.quotaSecondMatch.value, elements.quotaSecondName.value));
  return components;
}

function component(type: "user" | "client-id" | "ip", matchValue: string, nameValue: string): ClientQuotaEntityComponent {
  const match = matchValue as "exact" | "default";
  const name = nameValue.trim();
  if (match === "exact" && !name) throw new Error(`${type} exact name is required`);
  return { type, match, ...(match === "exact" ? { name } : {}) };
}

function entityLabel(components: ClientQuotaEntityComponent[]): string {
  return components.map((item) => `${item.type}=${item.match === "default" ? "<default>" : item.name}`).sort().join(", ");
}

function populateEntity(selected: QuotaRow | null): void {
  const components = selected?.components ?? [];
  const user = components.find((item) => item.type === "user");
  const client = components.find((item) => item.type === "client-id");
  const ip = components.find((item) => item.type === "ip");
  elements.quotaEntityKind.value = user && client ? "user-client-id" : ip ? "ip" : client ? "client-id" : "user";
  const first = user ?? ip ?? client;
  elements.quotaFirstMatch.value = first?.match ?? "exact";
  elements.quotaFirstName.value = first?.name ?? "";
  elements.quotaSecondMatch.value = client?.match ?? "exact";
  elements.quotaSecondName.value = client?.name ?? "";
}

function selectedQuota(): QuotaRow | null { return state.quotas.find((quota) => quotaKey(quota) === state.selectedQuotaKey) ?? null; }
function requestSignature(): string { return JSON.stringify(mutationRequest(false)); }
function operationMessage(result: OperationResponse): string { return result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${result.status}`; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function renderContext(): void {
  elements.quotaMutationContext.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  try { detail("Entity", entityLabel(entityComponents())); } catch { detail("Entity", "Incomplete"); }
  detail("Operation", mode === "delete" ? "Remove quota entry" : mode === "edit" ? "Replace quota value" : "Create quota entry");
  detail("Capability", hasCapability(mode === "delete" ? "quota.delete" : "quota.update") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail("Consequence", "Kafka will immediately apply this limit to matching clients");
}
function detail(label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; elements.quotaMutationContext.append(dt, dd); }
