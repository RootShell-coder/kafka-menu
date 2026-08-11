import { alterBrokerConfigs } from "../api/client";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchBrokerConfigChanged } from "./events";
import { clearFormFeedback, showFormError, showFormSuccess } from "./form-feedback";
import { state } from "./state";

let previewSignature = "";
let applyIdempotencyKey = "";

export function showBrokerConfigEditor(): void {
  const config = selectedConfig();
  if (!config || state.selectedBroker === null) return;
  previewSignature = "";
  applyIdempotencyKey = "";
  elements.brokerConfigBroker.value = String(config.broker_id);
  elements.brokerConfigName.value = config.name;
  elements.brokerConfigOperation.value = "set";
  elements.brokerConfigValue.value = config.value ?? "";
  elements.brokerConfigConfirm.value = "";
  clearFormFeedback(elements.brokerConfigError);
  elements.brokerConfigApply.disabled = true;
  updateBrokerConfigEditor();
  elements.brokerConfigDialog.showModal();
}

export function closeBrokerConfigEditor(): void { elements.brokerConfigDialog.close(); }

export function updateBrokerConfigEditor(): void {
  const config = selectedConfig(); if (!config) return;
  const deleting = elements.brokerConfigOperation.value === "delete";
  elements.brokerConfigValueField.hidden = deleting;
  elements.brokerConfigConfirmField.hidden = !deleting;
  elements.brokerConfigApply.disabled = true;
  previewSignature = "";
  applyIdempotencyKey = "";
  elements.brokerConfigContext.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Target", `broker ${config.broker_id} / ${config.name}`);
  detail("Current", config.sensitive ? "Not available" : config.value ?? "");
  detail("Requested", deleting ? "Delete dynamic override and restore inherited/default value" : elements.brokerConfigValue.value);
  detail("Capability", hasCapability("broker.alter_config") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only" : "Writable");
  detail("Broker API", state.clusterFeatures.find((item) => item.name === "broker.alter_config")?.supported ? "Supported" : "Unsupported");
  detail("Consequence", deleting ? "The effective broker value may change to a synonym or default" : "The dynamic broker value will be replaced");
}

export async function previewBrokerConfigChange(): Promise<void> {
  clearFormFeedback(elements.brokerConfigError);
  try {
    const request = mutationRequest(true);
    const result = await alterBrokerConfigs(request);
    if (result.status !== "previewed") throw new Error(operationMessage(result));
    previewSignature = signature();
    applyIdempotencyKey = idempotencyKey();
    elements.brokerConfigApply.disabled = false;
    showFormSuccess(elements.brokerConfigError, "Preview accepted by Kafka");
  } catch (error) {
    previewSignature = ""; applyIdempotencyKey = ""; elements.brokerConfigApply.disabled = true;
    showFormError(elements.brokerConfigError, error instanceof Error ? error.message : String(error));
  }
}

export async function applyBrokerConfigChange(): Promise<void> {
  if (previewSignature !== signature()) { showFormError(elements.brokerConfigError, "Run preview again after changing the request"); elements.brokerConfigApply.disabled = true; return; }
  const config = selectedConfig(); if (!config) return;
  if (elements.brokerConfigOperation.value === "delete" && elements.brokerConfigConfirm.value !== config.name) { showFormError(elements.brokerConfigError, "Type the exact configuration name to confirm deletion"); return; }
  try {
    const result = await alterBrokerConfigs(mutationRequest(false), applyIdempotencyKey);
    if (result.status !== "succeeded") throw new Error(operationMessage(result));
    if (result.operation_id) elements.statusText.textContent = `Broker config operation ${result.operation_id}: ${result.status}`;
    closeBrokerConfigEditor(); dispatchBrokerConfigChanged();
  } catch (error) { showFormError(elements.brokerConfigError, error instanceof Error ? error.message : String(error)); }
}

function selectedConfig() { return state.brokerConfigs.find((item) => item.broker_id === state.selectedBroker && item.name === state.selectedBrokerConfigName) ?? null; }
function mutationRequest(validateOnly: boolean) {
  const config = selectedConfig(); if (!config) throw new Error("No broker configuration is selected");
  const deleting = elements.brokerConfigOperation.value === "delete";
  return { broker_ids: [config.broker_id], set: deleting ? {} : { [config.name]: elements.brokerConfigValue.value }, delete: deleting ? [config.name] : [], validate_only: validateOnly };
}
function signature(): string { return JSON.stringify(mutationRequest(false)); }
function operationMessage(result: { status: string; targets: { error?: { message: string } }[] }): string { return result.targets.find((item) => item.error)?.error?.message ?? `Kafka operation status: ${result.status}`; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function detail(label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; elements.brokerConfigContext.append(dt, dd); }
