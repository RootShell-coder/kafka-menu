import { electPreferredLeaders, loadTopicDetail } from "../api/client";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { setStatus } from "./render";
import { state } from "./state";

export async function showPreferredLeaderDialog(): Promise<void> {
  const topic = state.selectedTopic;
  if (!topic) return;
  elements.preferredLeaderPartitions.replaceChildren();
  elements.preferredLeaderContext.replaceChildren();
  elements.preferredLeaderConfirm.value = "";
  elements.preferredLeaderError.textContent = "Loading partition leadership";
  elements.preferredLeaderSubmit.disabled = true;
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Topic", topic);
  detail("Capability", hasCapability("broker.elect_leader") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail("Consequence", "Kafka asks each selected partition to move leadership to the first replica; no replicas are moved");
  elements.preferredLeaderDialog.showModal();
  try {
    const response = await loadTopicDetail(topic);
    if (response.error_message) throw new Error(response.error_message);
    for (const partition of response.topic.partitions) {
      const preferred = partition.replicas[0];
      const label = document.createElement("label");
      label.className = "preview-row";
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.value = String(partition.id);
      checkbox.checked = partition.leader !== preferred;
      checkbox.addEventListener("change", updatePreferredLeaderState);
      label.append(checkbox, ` Partition ${partition.id}: leader ${partition.leader}, preferred ${preferred ?? "-"}`);
      elements.preferredLeaderPartitions.append(label);
    }
    elements.preferredLeaderError.textContent = "";
    updatePreferredLeaderState();
  } catch (error) {
    elements.preferredLeaderError.textContent = error instanceof Error ? error.message : String(error);
  }
}

export function closePreferredLeaderDialog(): void { elements.preferredLeaderDialog.close(); }

export function updatePreferredLeaderState(): void {
  const partitions = selectedPartitions();
  const expected = confirmation(partitions);
  elements.preferredLeaderSubmit.disabled = partitions.length === 0 || elements.preferredLeaderConfirm.value !== expected;
}

export async function submitPreferredLeaderElection(): Promise<boolean> {
  const topic = state.selectedTopic;
  const partitions = selectedPartitions();
  if (!topic || partitions.length === 0) { elements.preferredLeaderError.textContent = "Select at least one partition"; return false; }
  const expected = confirmation(partitions);
  if (elements.preferredLeaderConfirm.value !== expected) { elements.preferredLeaderError.textContent = `Type ${expected} to confirm`; return false; }
  try {
    const response = await electPreferredLeaders(topic, partitions, expected, idempotencyKey());
    if (response.operation.status === "failed") throw new Error(response.operation.error_message || "Kafka rejected preferred leader election");
    setStatus(`Preferred leader election ${response.created ? "submitted" : "already submitted"}: ${response.operation.id} (${response.operation.status})`);
    closePreferredLeaderDialog();
    return true;
  } catch (error) {
    elements.preferredLeaderError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

function selectedPartitions(): number[] { return [...elements.preferredLeaderPartitions.querySelectorAll<HTMLInputElement>("input:checked")].map((item) => Number(item.value)).sort((a, b) => a - b); }
function confirmation(partitions: number[]): string { return `ELECT ${state.selectedTopic ?? ""}:${partitions.join(",")}`; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function detail(label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; elements.preferredLeaderContext.append(dt, dd); }
