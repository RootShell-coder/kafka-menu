import { electUncleanLeaders, loadTopicDetail } from "../api/client";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { setStatus } from "./render";
import { state } from "./state";

export async function showUncleanLeaderDialog(): Promise<void> {
  const topic = state.selectedTopic;
  if (!topic) return;
  elements.uncleanLeaderPartitions.replaceChildren();
  elements.uncleanLeaderContext.replaceChildren();
  elements.uncleanLeaderConfirm.value = "";
  elements.uncleanLeaderError.textContent = "Loading leaderless partitions";
  elements.uncleanLeaderSubmit.disabled = true;
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Topic", topic);
  detail("Capability", hasCapability("broker.elect_unclean_leader") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only: operation denied" : "Writable");
  detail("Scope", "Only partitions without a current leader can be selected");
  detail("Consequence", "An out-of-sync replica may become leader and acknowledged records absent from that replica may be permanently lost");
  elements.uncleanLeaderDialog.showModal();
  try {
    const response = await loadTopicDetail(topic);
    if (response.error_message) throw new Error(response.error_message);
    const leaderless = response.topic.partitions.filter((partition) => partition.leader < 0);
    for (const partition of leaderless) {
      const label = document.createElement("label");
      label.className = "preview-row";
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.value = String(partition.id);
      checkbox.addEventListener("change", updateUncleanLeaderState);
      label.append(checkbox, ` Partition ${partition.id}: no leader; replicas ${partition.replicas.join(", ") || "none"}; ISR ${partition.isr.join(", ") || "empty"}`);
      elements.uncleanLeaderPartitions.append(label);
    }
    elements.uncleanLeaderError.textContent = leaderless.length === 0 ? "The selected topic has no leaderless partitions" : "";
    updateUncleanLeaderState();
  } catch (error) {
    elements.uncleanLeaderError.textContent = error instanceof Error ? error.message : String(error);
  }
}

export function closeUncleanLeaderDialog(): void { elements.uncleanLeaderDialog.close(); }

export function updateUncleanLeaderState(): void {
  const partitions = selectedPartitions();
  elements.uncleanLeaderSubmit.disabled = partitions.length === 0 || elements.uncleanLeaderConfirm.value !== confirmation(partitions);
}

export async function submitUncleanLeaderElection(): Promise<boolean> {
  const topic = state.selectedTopic;
  const partitions = selectedPartitions();
  if (!topic || partitions.length === 0) return fail("Select at least one leaderless partition");
  const expected = confirmation(partitions);
  if (elements.uncleanLeaderConfirm.value !== expected) return fail(`Type ${expected} to confirm the data-loss risk`);
  try {
    const response = await electUncleanLeaders(topic, partitions, expected, idempotencyKey());
    if (response.operation.status === "failed") throw new Error(response.operation.error_message || "Kafka rejected unclean leader election");
    setStatus(`Unclean leader election ${response.created ? "submitted" : "already submitted"}: ${response.operation.id} (${response.operation.status})`);
    closeUncleanLeaderDialog();
    return true;
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
}

function selectedPartitions(): number[] {
  return [...elements.uncleanLeaderPartitions.querySelectorAll<HTMLInputElement>("input:checked")].map((item) => Number(item.value)).sort((a, b) => a - b);
}
function confirmation(partitions: number[]): string { return `I ACCEPT DATA LOSS UNCLEAN ELECT ${state.selectedTopic ?? ""}:${partitions.join(",")}`; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function detail(label: string, value: string): void { const dt=document.createElement("dt"); dt.textContent=label; const dd=document.createElement("dd"); dd.textContent=value; elements.uncleanLeaderContext.append(dt,dd); }
function fail(message: string): false { elements.uncleanLeaderError.textContent=message; return false; }
