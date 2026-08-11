import {
  applyConsumerOffsetReset,
  applyConsumerOffsetDelete,
  deleteKafkaConsumerGroup,
  previewConsumerOffsetDelete,
  previewConsumerOffsetReset,
  removeConsumerGroupMembers,
} from "../api/client";
import type { ConsumerOffsetDeletePreviewResponse, ConsumerOffsetResetPreviewResponse, GroupOffsetRow } from "../api/types";
import { hasCapability } from "./access";
import { browserLocalDateTime } from "./browser-time";
import { elements } from "./dom";
import { dispatchConsumerGroupsChanged } from "./events";
import { setStatus } from "./render";
import { state } from "./state";

export type ConsumerGroupMutationMode = "reset" | "delete-offset" | "remove-members" | "delete-group";

let mode: ConsumerGroupMutationMode = "reset";
let resetPreview: ConsumerOffsetResetPreviewResponse | null = null;
let deletePreview: ConsumerOffsetDeletePreviewResponse | null = null;

export function showConsumerGroupMutationDialog(nextMode: ConsumerGroupMutationMode): void {
  const group = selectedGroup();
  if (!group) return;
  mode = nextMode;
  resetPreview = null;
  deletePreview = null;
  elements.consumerGroupForm.reset();
  elements.consumerGroupContext.replaceChildren();
  elements.consumerGroupTargets.replaceChildren();
  elements.consumerGroupResetPreview.replaceChildren();
  elements.consumerGroupError.textContent = "";
  elements.consumerGroupTitle.textContent = title(nextMode);
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Consumer group", group.group_id);
  detail("Current state", group.state || "-");
  detail("Capability", hasCapability(capability(nextMode)) ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  elements.consumerGroupResetFields.hidden = nextMode !== "reset";
  elements.consumerGroupTargets.hidden = nextMode === "reset" || nextMode === "delete-group";
  elements.consumerGroupPreviewButton.hidden = nextMode !== "reset" && nextMode !== "delete-offset";

  if (nextMode === "reset") prepareResetTargets();
  if (nextMode === "delete-offset") prepareOffsetTargets();
  if (nextMode === "remove-members") prepareMemberTargets();
  if (nextMode === "delete-group") detail("Consequence", "The inactive Kafka consumer group and all committed offsets will be deleted");
  updateConsumerGroupMutationState();
  elements.consumerGroupDialog.showModal();
}

export function closeConsumerGroupMutationDialog(): void { elements.consumerGroupDialog.close(); }

export function updateConsumerGroupResetFields(): void {
  const resetMode = elements.consumerGroupResetMode.value;
  if (resetMode === "timestamp" && !elements.consumerGroupResetTimestamp.value) elements.consumerGroupResetTimestamp.value = browserLocalDateTime();
  elements.consumerGroupResetOffsetField.hidden = resetMode !== "offset";
  elements.consumerGroupResetTimestampField.hidden = resetMode !== "timestamp";
  invalidateConsumerGroupPreview();
}

export function updateConsumerGroupResetTopic(): void {
  renderResetPartitions(elements.consumerGroupResetTopic.value);
  invalidateConsumerGroupPreview();
}

export function invalidateConsumerGroupPreview(): void {
  resetPreview = null;
  deletePreview = null;
  elements.consumerGroupResetPreview.replaceChildren();
  elements.consumerGroupConfirm.value = "";
  updateConsumerGroupMutationState();
}

export async function previewSelectedConsumerOffsets(): Promise<void> {
  const groupID = state.selectedGroup;
  if (!groupID) return;
  if (mode === "delete-offset") return previewSelectedConsumerOffsetDelete(groupID);
  const partitions = selectedValues(elements.consumerGroupResetPartitions).map(Number).sort((a, b) => a - b);
  if (partitions.length === 0) { fail("Select at least one partition"); return; }
  const resetMode = elements.consumerGroupResetMode.value as "earliest" | "latest" | "offset" | "timestamp";
  let timestamp = new Date(0).toISOString();
  if (resetMode === "timestamp") {
    const parsed = new Date(elements.consumerGroupResetTimestamp.value);
    if (!Number.isFinite(parsed.getTime())) { fail("Choose a valid timestamp"); return; }
    timestamp = parsed.toISOString();
  }
  elements.consumerGroupError.textContent = "Loading preview";
  try {
    resetPreview = await previewConsumerOffsetReset(groupID, {
      topic: elements.consumerGroupResetTopic.value,
      partitions,
      mode: resetMode,
      offset: Number(elements.consumerGroupResetOffset.value || 0),
      timestamp,
    });
    elements.consumerGroupResetPreview.replaceChildren();
    for (const item of resetPreview.offsets) {
      const row = document.createElement("div");
      row.className = "preview-row";
      row.textContent = `${item.topic}:${item.partition}  ${item.current} -> ${item.new_offset} (log end ${item.log_end})`;
      elements.consumerGroupResetPreview.append(row);
    }
    elements.consumerGroupError.textContent = `Type ${resetPreview.confirmation} to apply this preview`;
  } catch (error) { fail(errorMessage(error)); }
  updateConsumerGroupMutationState();
}

export function updateConsumerGroupMutationState(): void {
  const expected = confirmation();
  const hasTarget = mode === "reset" ? Boolean(resetPreview) : mode === "delete-offset" ? Boolean(deletePreview) : mode === "delete-group" || selectedValues(elements.consumerGroupTargets).length > 0;
  elements.consumerGroupApply.disabled = !hasTarget || elements.consumerGroupConfirm.value !== expected;
}

export async function submitConsumerGroupMutation(): Promise<boolean> {
  const groupID = state.selectedGroup;
  if (!groupID) return false;
  const expected = confirmation();
  if (!expected || elements.consumerGroupConfirm.value !== expected) return fail(`Type ${expected} to confirm`);
  try {
    let response;
    if (mode === "reset" && resetPreview) response = await applyConsumerOffsetReset(groupID, resetPreview.preview_token, expected, idempotencyKey());
    else if (mode === "delete-offset" && deletePreview) response = await applyConsumerOffsetDelete(groupID, deletePreview.preview_token, expected, idempotencyKey());
    else if (mode === "remove-members") response = await removeConsumerGroupMembers(groupID, selectedValues(elements.consumerGroupTargets).sort(), expected, idempotencyKey());
    else if (mode === "delete-group") response = await deleteKafkaConsumerGroup(groupID, expected, idempotencyKey());
    else return false;
    if (response.operation.status === "failed") throw new Error(response.operation.error_message || "Kafka rejected the operation");
    setStatus(`${response.operation.operation} ${response.created ? "submitted" : "already submitted"}: ${response.operation.id} (${response.operation.status})`);
    closeConsumerGroupMutationDialog();
    dispatchConsumerGroupsChanged();
    return true;
  } catch (error) { return fail(errorMessage(error)); }
}

function prepareResetTargets(): void {
  const topics = [...new Set(state.selectedGroupOffsets.map((item) => item.topic))].sort();
  elements.consumerGroupResetTopic.replaceChildren(...topics.map(option));
  renderResetPartitions(topics[0] ?? "");
  updateConsumerGroupResetFields();
}

function renderResetPartitions(topic: string): void {
  elements.consumerGroupResetPartitions.replaceChildren();
  for (const item of state.selectedGroupOffsets.filter((offset) => offset.topic === topic)) {
    elements.consumerGroupResetPartitions.append(targetLabel(String(item.partition), `${item.topic}:${item.partition}, current ${item.current}, log end ${item.log_end}`, true, true));
  }
}

function prepareOffsetTargets(): void {
  for (const item of state.selectedGroupOffsets) elements.consumerGroupTargets.append(targetLabel(offsetKey(item), `${item.topic}:${item.partition}, committed ${item.current}`, false));
  detail("Consequence", "Preview the selected committed offset before removal; the group may consume from its reset policy next time");
}

async function previewSelectedConsumerOffsetDelete(groupID: string): Promise<void> {
  const target = offsetByKey(selectedValues(elements.consumerGroupTargets)[0]);
  if (!target) { fail("Select one committed offset"); return; }
  elements.consumerGroupError.textContent = "Loading preview";
  try {
    deletePreview = await previewConsumerOffsetDelete(groupID, target.topic, target.partition);
    elements.consumerGroupResetPreview.replaceChildren();
    const row = document.createElement("div");
    row.className = "preview-row";
    row.textContent = `${deletePreview.topic}:${deletePreview.partition} committed ${deletePreview.current}, log end ${deletePreview.log_end}, lag ${deletePreview.lag} → inherited reset policy`;
    elements.consumerGroupResetPreview.append(row);
    elements.consumerGroupError.textContent = `Type ${deletePreview.confirmation} to apply this preview`;
  } catch (error) { fail(errorMessage(error)); }
  updateConsumerGroupMutationState();
}

function prepareMemberTargets(): void {
  for (const member of selectedGroup()?.member_details ?? []) {
    if (member.group_instance_id) elements.consumerGroupTargets.append(targetLabel(member.group_instance_id, `${member.group_instance_id} (${member.client_id || member.member_id})`, true));
  }
  detail("Consequence", "Selected static members will be removed from the group and must rejoin");
}

function selectedGroup() { return state.data?.consumer_groups?.find((item) => item.group_id === state.selectedGroup); }
function selectedValues(root: HTMLElement): string[] { return [...root.querySelectorAll<HTMLInputElement>("input:checked")].map((input) => input.value); }
function offsetByKey(key: string | undefined): GroupOffsetRow | undefined { return state.selectedGroupOffsets.find((item) => offsetKey(item) === key); }
function offsetKey(item: GroupOffsetRow): string { return `${item.topic}:${item.partition}`; }
function confirmation(): string {
  const groupID = state.selectedGroup ?? "";
  if (mode === "reset") return resetPreview?.confirmation ?? "";
  if (mode === "delete-group") return `DELETE GROUP ${groupID}`;
  if (mode === "remove-members") return `REMOVE MEMBERS ${groupID}:${selectedValues(elements.consumerGroupTargets).sort().join(",")}`;
  return deletePreview?.confirmation ?? "";
}
function targetLabel(value: string, text: string, multiple: boolean, checked = false): HTMLLabelElement { const label=document.createElement("label"); label.className="preview-row"; const input=document.createElement("input"); input.type=multiple?"checkbox":"radio"; input.name="consumer-group-target"; input.value=value; input.checked=checked; input.addEventListener("change",()=>{ if(mode==="reset" || mode==="delete-offset") invalidateConsumerGroupPreview(); else { elements.consumerGroupConfirm.value=""; updateConsumerGroupMutationState(); }}); label.append(input,` ${text}`); return label; }
function option(value: string): HTMLOptionElement { const item=document.createElement("option"); item.value=value; item.textContent=value; return item; }
function detail(label: string, value: string): void { const dt=document.createElement("dt"); dt.textContent=label; const dd=document.createElement("dd"); dd.textContent=value; elements.consumerGroupContext.append(dt,dd); }
function title(value: ConsumerGroupMutationMode): string { return ({reset:"Reset consumer offsets","delete-offset":"Delete committed offset","remove-members":"Remove static members","delete-group":"Delete consumer group"})[value]; }
function capability(value: ConsumerGroupMutationMode): string { return value === "remove-members" ? "consumer_group.remove_member" : value === "delete-group" ? "consumer_group.delete" : "consumer_group.offset_reset"; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function fail(message: string): false { elements.consumerGroupError.textContent=message; return false; }
