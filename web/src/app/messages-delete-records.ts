import { applyDeleteRecords, previewDeleteRecords } from "../api/client";
import type { DeleteRecordsPartitionRequest, DeleteRecordsResponse } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { state } from "./state";
import { requestMutationRefresh } from "./session-refresh-watcher";

let previewToken = "";
let previewSignature = "";
let applyIdempotencyKey = "";

export function showDeleteRecordsDialog(): void {
  const topic = state.selectedMessageTopic;
  if (!topic) return;
  elements.deleteRecordsTopic.value = topic;
  elements.deleteRecordsPartitions.replaceChildren();
  elements.deleteRecordsConfirm.value = "";
  elements.deleteRecordsError.textContent = "";
  elements.deleteRecordsPreview.replaceChildren();
  addDeleteRecordsPartition();
  invalidatePreview();
  elements.deleteRecordsDialog.showModal();
}

export function closeDeleteRecordsDialog(): void {
  elements.deleteRecordsDialog.close();
}

export function addDeleteRecordsPartition(): void {
  const row = document.createElement("div");
  row.className = "partition-boundary-row";
  const partitionLabel = document.createElement("label");
  partitionLabel.textContent = "Partition";
  const partition = document.createElement("input");
  partition.type = "number"; partition.min = "0"; partition.required = true;
  const offsetLabel = document.createElement("label");
  offsetLabel.textContent = "Delete before offset";
  const offset = document.createElement("input");
  offset.type = "number"; offset.min = "0"; offset.required = true;
  const remove = document.createElement("button");
  remove.type = "button"; remove.textContent = "×"; remove.title = "Remove partition boundary"; remove.setAttribute("aria-label", "Remove partition boundary");
  partitionLabel.append(partition); offsetLabel.append(offset); row.append(partitionLabel, offsetLabel, remove);
  partition.addEventListener("input", invalidatePreview);
  offset.addEventListener("input", invalidatePreview);
  remove.addEventListener("click", () => {
    if (elements.deleteRecordsPartitions.childElementCount <= 1) return;
    row.remove(); invalidatePreview();
  });
  elements.deleteRecordsPartitions.append(row);
  invalidatePreview();
}

export async function previewDeleteRecordsBoundaries(): Promise<void> {
  elements.deleteRecordsError.textContent = "";
  try {
    const topic = selectedTopic();
    const partitions = partitionRequests();
    const response = await previewDeleteRecords(topic, partitions);
    if (response.result.status !== "previewed" || !response.preview_token) throw new Error(operationMessage(response));
    previewToken = response.preview_token;
    previewSignature = requestSignature(topic, partitions);
    applyIdempotencyKey = idempotencyKey();
    renderPreview(response);
    updateApplyState();
  } catch (error) {
    invalidatePreview();
    elements.deleteRecordsError.textContent = error instanceof Error ? error.message : String(error);
  }
}

export async function submitDeleteRecords(): Promise<boolean> {
  elements.deleteRecordsError.textContent = "";
  try {
    const topic = selectedTopic();
    const partitions = partitionRequests();
    if (!previewToken || previewSignature !== requestSignature(topic, partitions)) throw new Error("Run preview again after changing partition boundaries");
    if (elements.deleteRecordsConfirm.value !== topic) throw new Error("Type the exact topic name to confirm deletion");
    const response = await applyDeleteRecords(previewToken, topic, applyIdempotencyKey);
    if (response.result.status !== "submitted") throw new Error(operationMessage(response));
    if (response.result.operation_id) elements.statusText.textContent = `Delete records operation ${response.result.operation_id}: ${response.result.status}`;
    previewToken = ""; previewSignature = ""; elements.deleteRecordsApply.disabled = true;
    elements.deleteRecordsError.textContent = "Delete-records request was accepted by Kafka";
    requestMutationRefresh(); return true;
  } catch (error) {
    elements.deleteRecordsError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

export function updateDeleteRecordsConfirmation(): void {
  updateApplyState();
}

function invalidatePreview(): void {
  previewToken = "";
  previewSignature = "";
  applyIdempotencyKey = "";
  elements.deleteRecordsApply.disabled = true;
  renderDeleteRecordsContext();
}

function updateApplyState(): void {
  elements.deleteRecordsApply.disabled = !previewToken || elements.deleteRecordsConfirm.value !== state.selectedMessageTopic;
}

function selectedTopic(): string {
  const topic = state.selectedMessageTopic;
  if (!topic || topic !== elements.deleteRecordsTopic.value) throw new Error("Selected topic changed; reopen the dialog");
  return topic;
}

function partitionRequests(): DeleteRecordsPartitionRequest[] {
  const requests: DeleteRecordsPartitionRequest[] = [];
  const seen = new Set<number>();
  for (const row of elements.deleteRecordsPartitions.querySelectorAll<HTMLElement>(".partition-boundary-row")) {
    const inputs = row.querySelectorAll<HTMLInputElement>("input");
    const partition = safeInteger(inputs[0]?.value ?? "", "Partition");
    const beforeOffset = safeInteger(inputs[1]?.value ?? "", "Before offset");
    if (seen.has(partition)) throw new Error(`Partition ${partition} is listed more than once`);
    seen.add(partition);
    requests.push({ partition, before_offset: beforeOffset });
  }
  if (requests.length === 0) throw new Error("At least one partition boundary is required");
  return requests.sort((a, b) => a.partition - b.partition);
}

function safeInteger(value: string, label: string): number {
  const parsed = Number(value);
  if (!value.trim() || !Number.isSafeInteger(parsed) || parsed < 0) throw new Error(`${label} must be a non-negative safe integer`);
  return parsed;
}

function requestSignature(topic: string, partitions: DeleteRecordsPartitionRequest[]): string {
  return JSON.stringify({ topic, partitions });
}

function renderPreview(response: DeleteRecordsResponse): void {
  renderDeleteRecordsContext();
  detail("Topic", response.topic);
  for (const boundary of response.partitions) {
    detail(`Partition ${boundary.partition}`, `oldest ${boundary.current_oldest} → delete before ${boundary.before_offset} → log end ${boundary.log_end}`);
  }
  detail("Preview expires", response.expires_at ? new Date(response.expires_at).toLocaleString() : "Soon");
  detail("Consequence", "Records before each boundary become unavailable and this operation cannot be rolled back");
}

function renderDeleteRecordsContext(): void {
  elements.deleteRecordsPreview.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Target", state.selectedMessageTopic ?? "No topic selected");
  detail("Capability", hasCapability("topic.delete_records") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
}

function detail(label: string, value: string): void {
  const dt = document.createElement("dt"); dt.textContent = label;
  const dd = document.createElement("dd"); dd.textContent = value;
  elements.deleteRecordsPreview.append(dt, dd);
}

function operationMessage(response: DeleteRecordsResponse): string {
  return response.result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${response.result.status}`;
}

function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
