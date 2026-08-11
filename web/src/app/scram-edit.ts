import { deleteSCRAMCredential, upsertSCRAMCredential } from "../api/client";
import type { SCRAMRow } from "../api/types";
import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchSCRAMChanged } from "./events";
import { scramKey } from "./scram";
import { state } from "./state";

export type SCRAMMutationMode = "create" | "edit" | "delete";
let mode: SCRAMMutationMode = "create";
let applyIdempotencyKey = "";

export function showSCRAMMutationDialog(nextMode: SCRAMMutationMode): void {
  mode = nextMode;
  const selected = selectedCredential();
  if (mode !== "create" && !selected) return;
  elements.scramMutationTitle.textContent = mode === "create" ? "Create SCRAM credential" : mode === "edit" ? "Replace SCRAM password" : "Delete SCRAM credential";
  elements.scramUser.value = selected?.user ?? "";
  elements.scramMechanism.value = selected?.mechanism ?? "SCRAM-SHA-512";
  elements.scramIterations.value = String(selected?.iterations && selected.iterations >= 4096 ? selected.iterations : 4096);
  elements.scramPassword.value = "";
  elements.scramConfirm.value = "";
  elements.scramMutationError.textContent = "";
  applyIdempotencyKey = idempotencyKey();
  elements.scramUser.readOnly = mode !== "create";
  elements.scramMechanism.disabled = mode !== "create";
  elements.scramIterationsField.hidden = mode === "delete";
  elements.scramPasswordField.hidden = mode === "delete";
  elements.scramMutationApply.classList.toggle("danger", mode === "delete");
  renderContext();
  elements.scramMutationDialog.showModal();
}

export function closeSCRAMMutationDialog(): void {
  elements.scramPassword.value = "";
  elements.scramMutationDialog.close();
}

export function updateSCRAMMutation(): void { applyIdempotencyKey = idempotencyKey(); renderContext(); }

export async function submitSCRAMMutation(): Promise<boolean> {
  elements.scramMutationError.textContent = "";
  const user = elements.scramUser.value.trim();
  const mechanism = elements.scramMechanism.value;
  const confirmation = `${user}:${mechanism}`;
  if (!user) { elements.scramMutationError.textContent = "User is required"; return false; }
  if (elements.scramConfirm.value !== confirmation) { elements.scramMutationError.textContent = `Type ${confirmation} to confirm`; return false; }
  try {
    const result = mode === "delete"
      ? await deleteSCRAMCredential(user, mechanism, confirmation, applyIdempotencyKey)
      : await upsertSCRAMCredential(user, mechanism, iterations(), utf8Base64(elements.scramPassword.value), applyIdempotencyKey);
    if (result.status !== "succeeded") throw new Error(result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${result.status}`);
    if (result.operation_id) elements.statusText.textContent = `SCRAM operation ${result.operation_id}: ${result.status}`;
    elements.scramPassword.value = "";
    closeSCRAMMutationDialog(); dispatchSCRAMChanged(); return true;
  } catch (error) {
    elements.scramPassword.value = "";
    elements.scramMutationError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

function iterations(): number {
  const value = Number(elements.scramIterations.value);
  if (!Number.isSafeInteger(value) || value < 4096) throw new Error("Iterations must be an integer of at least 4096");
  if (!elements.scramPassword.value) throw new Error("New password is required");
  return value;
}

function selectedCredential(): SCRAMRow | null { return state.scramCredentials.find((item) => scramKey(item) === state.selectedSCRAMKey) ?? null; }
function utf8Base64(value: string): string { const bytes = new TextEncoder().encode(value); let binary = ""; for (const byte of bytes) binary += String.fromCharCode(byte); return btoa(binary); }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function renderContext(): void {
  elements.scramMutationContext.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-");
  detail("Target", `${elements.scramUser.value || "user"}:${elements.scramMechanism.value}`);
  detail("Operation", mode === "delete" ? "Delete selected mechanism" : mode === "edit" ? "Replace credential" : "Create credential");
  if (mode !== "delete") detail("Iterations", elements.scramIterations.value || "Incomplete");
  detail("Capability", hasCapability(mode === "delete" ? "scram.delete" : "scram.update") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only" : "Writable");
  detail("Password", mode === "delete" ? "Credential mechanism will be removed" : "Write only; never stored, echoed or audited");
  detail("Consequence", mode === "delete" ? "Clients using this mechanism will fail authentication" : "Existing clients must use the new password after the broker applies it");
}
function detail(label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; elements.scramMutationContext.append(dt, dd); }
