import { alterTopicConfigs, createTopic, createTopicPartitions, deleteTopic, loadTopicDetail } from "../api/client";
import type { AlterTopicConfigsRequest, CreatePartitionsRequest, CreateTopicRequest, OperationResponse } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchTopicsChanged } from "./events";
import { clearFormFeedback, showFormError, showFormSuccess } from "./form-feedback";
import { state } from "./state";
import { clearTopicConfigDiff, readTopicConfigChange, renderTopicConfigDiff, resetTopicConfigWizard } from "./topic-config-wizard";

export type TopicMutationMode = "create" | "partitions" | "configs" | "delete";

let mode: TopicMutationMode = "create";
let previewSignature = "";
let applyIdempotencyKey = "";

export async function showTopicMutationDialog(nextMode: TopicMutationMode): Promise<void> {
  mode = nextMode;
  previewSignature = "";
  const selected = state.data?.topics?.find((topic) => topic.name === state.selectedTopic) ?? null;
  if (mode !== "create" && !selected) return;
  elements.topicMutationTitle.textContent = topicMutationTitle(mode);
  elements.topicMutationName.value = mode === "create" ? "" : selected?.name ?? "";
  elements.topicMutationName.readOnly = mode !== "create";
  elements.topicCreatePartitions.value = "1";
  elements.topicCreateReplication.value = "1";
  elements.topicTotalPartitions.value = selected ? String(selected.partitions + 1) : "";
  if (mode === "configs" && state.selectedTopicDetail?.name !== selected?.name) {
    try { state.selectedTopicDetail = (await loadTopicDetail(selected?.name ?? "")).topic; } catch { state.selectedTopicDetail = null; }
  }
  const detail = state.selectedTopicDetail;
  const configEntries = mode === "configs" && detail && detail.name === selected?.name ? detail.config_entries : [];
  resetTopicConfigWizard(configEntries);
  elements.topicMutationConfirm.value = "";
  clearFormFeedback(elements.topicMutationError);
  elements.topicCreateFields.hidden = mode !== "create";
  elements.topicPartitionsField.hidden = mode !== "partitions";
  elements.topicConfigSetField.hidden = mode !== "create" && mode !== "configs";
  elements.topicConfigDeleteField.hidden = mode !== "configs";
  elements.topicMutationPreview.hidden = mode === "delete";
  elements.topicMutationApply.classList.toggle("danger", mode === "delete");
  invalidateTopicPreview();
  if (mode === "delete") applyIdempotencyKey = idempotencyKey();
  renderTopicMutationContext();
  elements.topicMutationDialog.showModal();
}

export function closeTopicMutationDialog(): void {
  elements.topicMutationDialog.close();
}

export function invalidateTopicPreview(): void {
  previewSignature = "";
  applyIdempotencyKey = "";
  clearTopicConfigDiff();
  updateTopicMutationApplyState();
  renderTopicMutationContext();
}

export function updateTopicMutationApplyState(): void {
  const confirmed = elements.topicMutationConfirm.value === elements.topicMutationName.value && elements.topicMutationName.value !== "";
  elements.topicMutationApply.disabled = !confirmed || (mode !== "delete" && !previewSignature);
}

export async function previewTopicMutation(): Promise<void> {
  clearFormFeedback(elements.topicMutationError);
  try {
    const result = await executeTopicMutation(true);
    if (result.status !== "previewed") throw new Error(operationMessage(result));
    previewSignature = mutationSignature();
    applyIdempotencyKey = idempotencyKey();
    if (mode === "configs" || mode === "create") renderTopicConfigDiff(topicConfigChange());
    showFormSuccess(elements.topicMutationError, "Preview accepted by Kafka");
    updateTopicMutationApplyState();
  } catch (error) {
    previewSignature = "";
    applyIdempotencyKey = "";
    updateTopicMutationApplyState();
    showFormError(elements.topicMutationError, error instanceof Error ? error.message : String(error));
  }
}

export async function applyTopicMutation(): Promise<boolean> {
  clearFormFeedback(elements.topicMutationError);
  try {
    const topic = topicName();
    if (elements.topicMutationConfirm.value !== topic) throw new Error("Type the exact topic name to confirm the operation");
    if (mode !== "delete" && previewSignature !== mutationSignature()) throw new Error("Run preview again after changing the request");
    const result = await executeTopicMutation(false);
    if (result.status !== "succeeded") throw new Error(operationMessage(result));
    if (result.operation_id) elements.statusText.textContent = `Topic operation ${result.operation_id}: ${result.status}`;
    closeTopicMutationDialog();
    dispatchTopicsChanged();
    return true;
  } catch (error) {
    showFormError(elements.topicMutationError, error instanceof Error ? error.message : String(error));
    return false;
  }
}

function executeTopicMutation(validateOnly: boolean): Promise<OperationResponse> {
  const topic = topicName();
  switch (mode) {
    case "create":
      return createTopic(createRequest(validateOnly), validateOnly ? "" : applyIdempotencyKey);
    case "partitions":
      return createTopicPartitions(topic, partitionsRequest(validateOnly), validateOnly ? "" : applyIdempotencyKey);
    case "configs":
      return alterTopicConfigs(topic, configsRequest(validateOnly), validateOnly ? "" : applyIdempotencyKey);
    case "delete":
      return deleteTopic(topic, elements.topicMutationConfirm.value, applyIdempotencyKey);
  }
}

function createRequest(validateOnly: boolean): CreateTopicRequest {
  const change = topicConfigChange();
  return {
    name: topicName(),
    partitions: positiveInteger(elements.topicCreatePartitions.value, "Partitions"),
    replication_factor: positiveInteger(elements.topicCreateReplication.value, "Replication factor"),
    configs: change.set,
    validate_only: validateOnly,
  };
}

function partitionsRequest(validateOnly: boolean): CreatePartitionsRequest {
  const total = positiveInteger(elements.topicTotalPartitions.value, "Total partitions");
  const current = state.data?.topics?.find((topic) => topic.name === state.selectedTopic)?.partitions ?? 0;
  if (total <= current) throw new Error(`Total partitions must be greater than the current count of ${current}`);
  return { total_partitions: total, validate_only: validateOnly };
}

function configsRequest(validateOnly: boolean): AlterTopicConfigsRequest {
  const change = topicConfigChange();
  if (Object.keys(change.set).length === 0 && change.delete.length === 0) throw new Error("At least one configuration change is required");
  return { ...change, validate_only: validateOnly };
}

function topicConfigChange() {
  const selected = state.data?.topics?.find((topic) => topic.name === state.selectedTopic);
  const replicationFactor = mode === "create"
    ? positiveInteger(elements.topicCreateReplication.value, "Replication factor")
    : selected?.replication_factor ?? 1;
  return readTopicConfigChange(replicationFactor, mode === "create");
}

function topicName(): string {
  const topic = elements.topicMutationName.value.trim();
  if (!topic) throw new Error("Topic name is required");
  if (mode !== "create" && topic !== state.selectedTopic) throw new Error("Selected topic changed; reopen the dialog");
  return topic;
}

function positiveInteger(value: string, label: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) throw new Error(`${label} must be a positive integer`);
  return parsed;
}

function mutationSignature(): string {
  switch (mode) {
    case "create": return JSON.stringify(createRequest(false));
    case "partitions": return JSON.stringify(partitionsRequest(false));
    case "configs": return JSON.stringify(configsRequest(false));
    case "delete": return topicName();
  }
}

function renderTopicMutationContext(): void {
  elements.topicMutationContext.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Target", elements.topicMutationName.value || "New topic");
  const selected = state.data?.topics?.find((topic) => topic.name === state.selectedTopic);
  if (selected && mode !== "create") detail("Current", `${selected.partitions} partitions, replication ${selected.replication_factor}`);
  detail("Operation", topicMutationTitle(mode));
  detail("Capability", hasCapability(topicMutationCapability(mode)) ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail("Consequence", consequence(mode));
}

function topicMutationCapability(value: TopicMutationMode): string {
  return { create: "topic.create", partitions: "topic.manage_partitions", configs: "topic.alter_config", delete: "topic.delete" }[value];
}

function topicMutationTitle(value: TopicMutationMode): string {
  return { create: "Create topic", partitions: "Increase topic partitions", configs: "Change topic configuration", delete: "Delete topic" }[value];
}

function consequence(value: TopicMutationMode): string {
  return {
    create: "A new Kafka topic and its partitions will be created",
    partitions: "Partition count cannot be decreased and keyed ordering may change",
    configs: "Dynamic topic overrides will be set or removed",
    delete: "The topic and all of its records will be permanently deleted",
  }[value];
}

function operationMessage(result: OperationResponse): string {
  return result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${result.status}`;
}

function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }

function detail(label: string, value: string): void {
  const dt = document.createElement("dt"); dt.textContent = label;
  const dd = document.createElement("dd"); dd.textContent = value;
  elements.topicMutationContext.append(dt, dd);
}
