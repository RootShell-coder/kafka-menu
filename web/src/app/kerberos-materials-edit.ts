import { addKerberosMaterial, deleteKerberosMaterial, replaceKerberosMaterial } from "../api/client";
import { confirmDangerAction } from "./confirm";
import { elements } from "./dom";
import { kerberosMaterialsChangedEvent } from "./events";
import { setStatus } from "./render";
import { state } from "./state";

let replacing = false;

export function showAddKerberosMaterialDialog(): void {
  replacing = false;
  elements.kerberosMaterialForm.reset();
  elements.kerberosMaterialTitle.textContent = "Add Kerberos material";
  elements.kerberosMaterialID.disabled = false;
  elements.kerberosMaterialKind.disabled = false;
  elements.kerberosMaterialError.textContent = "";
  elements.kerberosMaterialDialog.showModal();
  elements.kerberosMaterialID.focus();
}

export function showReplaceKerberosMaterialDialog(): void {
  const selected = state.kerberosMaterials.find((item) => item.id === state.selectedKerberosMaterialID);
  if (!selected) return;
  replacing = true;
  elements.kerberosMaterialForm.reset();
  elements.kerberosMaterialTitle.textContent = `Replace ${selected.id}`;
  elements.kerberosMaterialID.value = selected.id;
  elements.kerberosMaterialKind.value = selected.kind;
  elements.kerberosMaterialID.disabled = true;
  elements.kerberosMaterialKind.disabled = true;
  elements.kerberosMaterialError.textContent = "";
  elements.kerberosMaterialDialog.showModal();
  elements.kerberosMaterialFile.focus();
}

export function closeKerberosMaterialDialog(): void { elements.kerberosMaterialDialog.close(); }

export async function submitKerberosMaterial(): Promise<boolean> {
  const file = elements.kerberosMaterialFile.files?.[0];
  if (!file) { elements.kerberosMaterialError.textContent = "Select a Kerberos material file."; return false; }
  try {
    const encoded = bytesToBase64(new Uint8Array(await file.arrayBuffer()));
    const id = elements.kerberosMaterialID.value.trim();
    if (replacing) await replaceKerberosMaterial(id, encoded);
    else await addKerberosMaterial(id, elements.kerberosMaterialKind.value, encoded);
    elements.kerberosMaterialDialog.close();
    setStatus(`Kerberos material ${id} saved`);
    window.dispatchEvent(new Event(kerberosMaterialsChangedEvent));
    return true;
  } catch (error) {
    elements.kerberosMaterialError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

export async function deleteSelectedKerberosMaterial(): Promise<void> {
  const selected = state.kerberosMaterials.find((item) => item.id === state.selectedKerberosMaterialID);
  if (!selected) return;
  if (!await confirmDangerAction({ title: "Delete Kerberos material", message: `Delete ${selected.id}?`, confirmLabel: "Delete" })) return;
  try {
    await deleteKerberosMaterial(selected.id);
    state.selectedKerberosMaterialID = null;
    setStatus(`Kerberos material ${selected.id} deleted`);
    window.dispatchEvent(new Event(kerberosMaterialsChangedEvent));
  } catch (error) { setStatus(error instanceof Error ? error.message : String(error)); }
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  for (let offset = 0; offset < bytes.length; offset += 0x8000) binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
  return btoa(binary);
}
