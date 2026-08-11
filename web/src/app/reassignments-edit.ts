import { cancelReassignment, loadBrokers, loadTopicDetail, previewReassignment, startReassignment } from "../api/client";
import type { BrokerRow, PartitionRow, ReassignmentChangeRequest, ReassignmentPlanResponse, ReassignmentRow } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchReassignmentsChanged } from "./events";
import { reassignmentKey } from "./reassignments";
import { setStatus } from "./render";
import { state } from "./state";

let preview: ReassignmentPlanResponse | null = null;
let availableBrokers: BrokerRow[] = [];
let availablePartitions: PartitionRow[] = [];

export async function showReassignmentPlanDialog(): Promise<void> {
  preview = null;
  elements.reassignmentPlanTopic.replaceChildren(...(state.data?.topics ?? []).filter((topic) => !topic.internal).map((topic) => option(topic.name)));
  elements.reassignmentPlanTopic.value = state.selectedTopic ?? elements.reassignmentPlanTopic.options[0]?.value ?? "";
  elements.reassignmentPlanChanges.replaceChildren();
  elements.reassignmentPlanConfirm.value = "";
  elements.reassignmentPlanError.textContent = "";
  elements.reassignmentPlanPreview.replaceChildren();
  updateReassignmentPlanState();
  elements.reassignmentPlanDialog.showModal();
  await loadReassignmentChoices();
}

export function closeReassignmentPlanDialog(): void {
  preview = null;
  elements.reassignmentPlanDialog.close();
}

export function addReassignmentChange(): void {
  if (availablePartitions.length === 0 || availableBrokers.length === 0) {
    elements.reassignmentPlanError.textContent = "Topic partitions and brokers must load before adding a change";
    return;
  }
  const used = usedPartitions();
  const row = document.createElement("div");
  row.className = "partition-boundary-row";
  const partitionLabel = document.createElement("label");
  partitionLabel.textContent = "Partition ";
  const partitionSelect = document.createElement("select");
  partitionSelect.dataset.field = "partition";
  partitionSelect.append(...availablePartitions.map((partition) => option(String(partition.id), String(partition.id))));
  partitionLabel.append(partitionSelect);
  const replicasLabel = document.createElement("label");
  replicasLabel.textContent = "Target brokers ";
  const replicasSelect = document.createElement("select");
  replicasSelect.dataset.field = "replicas";
  replicasSelect.multiple = true;
  replicasSelect.size = Math.min(Math.max(availableBrokers.length, 2), 6);
  replicasSelect.append(...availableBrokers.map((broker) => option(String(broker.id), `${broker.id} - ${broker.host || broker.addr}${broker.rack ? ` (${broker.rack})` : ""}`)));
  replicasLabel.append(replicasSelect);
  const remove = document.createElement("button");
  remove.type = "button"; remove.dataset.action = "remove"; remove.title = "Remove partition"; remove.setAttribute("aria-label", "Remove partition"); remove.textContent = "×";
  row.append(partitionLabel, replicasLabel, remove);
  partitionSelect.addEventListener("change", () => { selectCurrentReplicas(row); invalidateReassignmentPreview(); });
  replicasSelect.addEventListener("change", invalidateReassignmentPreview);
  row.querySelector<HTMLButtonElement>("[data-action=remove]")?.addEventListener("click", () => {
    row.remove();
    invalidateReassignmentPreview();
  });
  elements.reassignmentPlanChanges.append(row);
  const firstUnused = availablePartitions.find((partition) => !used.has(partition.id));
  if (firstUnused) partitionSelect.value = String(firstUnused.id);
  selectCurrentReplicas(row);
  invalidateReassignmentPreview();
}

export async function loadReassignmentChoices(): Promise<void> {
  preview = null;
  availableBrokers = [];
  availablePartitions = [];
  elements.reassignmentPlanChanges.replaceChildren();
  elements.reassignmentPlanError.textContent = "Loading topic partitions and brokers";
  elements.reassignmentPlanAdd.disabled = true;
  elements.reassignmentPlanPreviewButton.disabled = true;
  try {
    const topic = elements.reassignmentPlanTopic.value;
    if (!topic) throw new Error("No non-internal topic is available");
    const [brokers, detailResponse] = await Promise.all([loadBrokers(), loadTopicDetail(topic)]);
    if (brokers.error_message) throw new Error(brokers.error_message);
    if (detailResponse.error_message) throw new Error(detailResponse.error_message);
    availableBrokers = (brokers.brokers ?? []).sort((a, b) => a.id - b.id);
    availablePartitions = (detailResponse.topic?.partitions ?? []).slice().sort((a, b) => a.id - b.id);
    if (availableBrokers.length === 0) throw new Error("Kafka metadata contains no brokers available for reassignment");
    if (availablePartitions.length === 0) throw new Error("The selected topic has no partitions");
    elements.reassignmentPlanError.textContent = "";
    elements.reassignmentPlanAdd.disabled = false;
    elements.reassignmentPlanPreviewButton.disabled = false;
    addReassignmentChange();
  } catch (error) {
    elements.reassignmentPlanError.textContent = errorMessage(error);
  }
  updateReassignmentPlanState();
}

export function invalidateReassignmentPreview(): void {
  preview = null;
  elements.reassignmentPlanPreview.replaceChildren();
  elements.reassignmentPlanStart.disabled = true;
  updateReassignmentPlanState();
}

export function updateReassignmentPlanState(): void {
  elements.reassignmentPlanStart.disabled = !preview || elements.reassignmentPlanConfirm.value !== preview.topic;
  elements.reassignmentPlanContext.replaceChildren();
  detail(elements.reassignmentPlanContext, "Cluster", state.data?.active_cluster.name ?? "-");
  detail(elements.reassignmentPlanContext, "Target", elements.reassignmentPlanTopic.value.trim() || "Topic not selected");
  detail(elements.reassignmentPlanContext, "Capability", hasCapability("topic.manage_partitions") ? "Allowed" : "Denied");
  detail(elements.reassignmentPlanContext, "Policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable cluster");
  detail(elements.reassignmentPlanContext, "Consequence", "Replica movement consumes broker network and disk bandwidth until reconciled");
}

export async function previewReassignmentPlan(): Promise<void> {
  elements.reassignmentPlanError.textContent = "";
  try {
    const topic = elements.reassignmentPlanTopic.value.trim();
    if (!topic) throw new Error("Topic is required");
    const changes = readChanges();
    preview = await previewReassignment(topic, changes);
    renderPreview(preview);
    updateReassignmentPlanState();
  } catch (error) {
    preview = null;
    elements.reassignmentPlanStart.disabled = true;
    elements.reassignmentPlanError.textContent = errorMessage(error);
  }
}

export async function submitReassignmentPlan(): Promise<boolean> {
  if (!preview) {
    elements.reassignmentPlanError.textContent = "Preview the reassignment before starting it";
    return false;
  }
  if (elements.reassignmentPlanConfirm.value !== preview.topic) {
    elements.reassignmentPlanError.textContent = `Type ${preview.topic} to confirm`;
    return false;
  }
  try {
    const response = await startReassignment(preview.preview_token, preview.topic, idempotencyKey());
    const status = response.operation.status;
    if (status === "failed") throw new Error(response.operation.error_message || "Kafka rejected the reassignment");
    setStatus(`Reassignment ${response.created ? "submitted" : "already submitted"}: ${response.operation.id} (${status})`);
    closeReassignmentPlanDialog();
    dispatchReassignmentsChanged();
    return true;
  } catch (error) {
    elements.reassignmentPlanError.textContent = errorMessage(error);
    return false;
  }
}

export function showReassignmentCancelDialog(): void {
  const selected = selectedReassignment();
  if (!selected) return;
  elements.reassignmentCancelContext.replaceChildren();
  detail(elements.reassignmentCancelContext, "Cluster", state.data?.active_cluster.name ?? "-");
  detail(elements.reassignmentCancelContext, "Target", `${selected.topic}:${selected.partition}`);
  detail(elements.reassignmentCancelContext, "Current replicas", replicaList(selected.replicas));
  detail(elements.reassignmentCancelContext, "Capability", hasCapability("topic.manage_partitions") ? "Allowed" : "Denied");
  detail(elements.reassignmentCancelContext, "Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail(elements.reassignmentCancelContext, "Consequence", "Kafka stops the selected replica movement; already completed movement may remain");
  elements.reassignmentCancelConfirm.value = "";
  elements.reassignmentCancelError.textContent = "";
  elements.reassignmentCancelDialog.showModal();
}

export function closeReassignmentCancelDialog(): void { elements.reassignmentCancelDialog.close(); }

export async function submitReassignmentCancel(): Promise<boolean> {
  const selected = selectedReassignment();
  if (!selected) return false;
  const confirmation = `CANCEL ${selected.topic}:${selected.partition}`;
  if (elements.reassignmentCancelConfirm.value !== confirmation) {
    elements.reassignmentCancelError.textContent = `Type ${confirmation} to confirm`;
    return false;
  }
  try {
    const response = await cancelReassignment(selected.topic, [selected.partition], confirmation, idempotencyKey());
    if (response.operation.status === "failed") throw new Error(response.operation.error_message || "Kafka rejected the cancellation");
    setStatus(`Cancellation ${response.created ? "submitted" : "already submitted"}: ${response.operation.id} (${response.operation.status})`);
    closeReassignmentCancelDialog();
    dispatchReassignmentsChanged();
    return true;
  } catch (error) {
    elements.reassignmentCancelError.textContent = errorMessage(error);
    return false;
  }
}

function readChanges(): ReassignmentChangeRequest[] {
  const changes = [...elements.reassignmentPlanChanges.querySelectorAll<HTMLElement>(".partition-boundary-row")].map((row) => {
    const partition = Number(row.querySelector<HTMLSelectElement>("[data-field=partition]")?.value);
    const replicas = [...(row.querySelector<HTMLSelectElement>("[data-field=replicas]")?.selectedOptions ?? [])].map((item) => Number(item.value));
    if (!Number.isSafeInteger(partition) || partition < 0) throw new Error("Every partition must be a non-negative integer");
    if (replicas.length === 0 || new Set(replicas).size !== replicas.length || replicas.some((broker) => broker < 0)) throw new Error(`Partition ${partition} target broker IDs must be unique non-negative integers`);
    return { partition, target_replicas: replicas };
  });
  if (changes.length === 0 || new Set(changes.map((item) => item.partition)).size !== changes.length) throw new Error("At least one unique partition is required");
  return changes;
}

function renderPreview(value: ReassignmentPlanResponse): void {
  elements.reassignmentPlanPreview.replaceChildren();
  for (const change of value.changes) {
    const row = document.createElement("div");
    row.className = "preview-row";
    row.textContent = `Partition ${change.partition}: ${replicaList(change.current_replicas)} -> ${replicaList(change.target_replicas)} | add ${replicaList(change.adding_replicas)} | remove ${replicaList(change.removing_replicas)}`;
    elements.reassignmentPlanPreview.append(row);
  }
}

function selectedReassignment(): ReassignmentRow | null { return state.reassignments.find((item) => reassignmentKey(item) === state.selectedReassignmentKey) ?? null; }
function selectCurrentReplicas(row: HTMLElement): void {
  const partitionID = Number(row.querySelector<HTMLSelectElement>("[data-field=partition]")?.value);
  const current = new Set(availablePartitions.find((partition) => partition.id === partitionID)?.replicas ?? []);
  row.querySelector<HTMLSelectElement>("[data-field=replicas]")?.querySelectorAll("option").forEach((item) => { item.selected = current.has(Number(item.value)); });
}
function usedPartitions(): Set<number> { return new Set([...elements.reassignmentPlanChanges.querySelectorAll<HTMLSelectElement>("[data-field=partition]")].map((item) => Number(item.value))); }
function option(value: string, label = value): HTMLOptionElement { const item = document.createElement("option"); item.value = value; item.textContent = label; return item; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function replicaList(values: number[] | null | undefined): string { return values?.length ? values.join(",") : "-"; }
function detail(list: HTMLDListElement, label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; list.append(dt, dd); }
