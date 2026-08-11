import { addCertificateMaterial, deleteCertificateMaterial, replaceCertificateMaterial } from "../api/client";
import { confirmDangerAction } from "./confirm";
import { elements } from "./dom";
import { certificatesChangedEvent } from "./events";
import { setStatus } from "./render";
import { state } from "./state";

let replacing = false;

export function showAddCertificateDialog(): void {
  replacing = false;
  elements.certificateEditorForm.reset();
  elements.certificateEditorTitle.textContent = "Add certificate material";
  elements.certificateEditorID.disabled = false;
  elements.certificateEditorKind.disabled = false;
  elements.certificateEditorError.textContent = "";
  elements.certificateEditorDialog.showModal();
  elements.certificateEditorID.focus();
}

export function showReplaceCertificateDialog(): void {
  const selected = state.certificateMaterials.find((item) => item.id === state.selectedCertificateID);
  if (!selected) return;
  replacing = true;
  elements.certificateEditorForm.reset();
  elements.certificateEditorTitle.textContent = `Replace ${selected.id}`;
  elements.certificateEditorID.value = selected.id;
  elements.certificateEditorKind.value = selected.kind;
  elements.certificateEditorID.disabled = true;
  elements.certificateEditorKind.disabled = true;
  elements.certificateEditorError.textContent = "";
  elements.certificateEditorDialog.showModal();
  elements.certificateEditorFile.focus();
}

export function closeCertificateDialog(): void { elements.certificateEditorDialog.close(); }

export async function submitCertificateEditor(): Promise<boolean> {
  const file = elements.certificateEditorFile.files?.[0];
  if (!file) { elements.certificateEditorError.textContent = "Select a PEM file."; return false; }
  try {
    const encoded = bytesToBase64(new Uint8Array(await file.arrayBuffer()));
    if (replacing) await replaceCertificateMaterial(elements.certificateEditorID.value, encoded);
    else await addCertificateMaterial(elements.certificateEditorID.value.trim(), elements.certificateEditorKind.value, encoded);
    elements.certificateEditorDialog.close();
    setStatus(`Certificate material ${elements.certificateEditorID.value} saved`);
    window.dispatchEvent(new Event(certificatesChangedEvent));
    return true;
  } catch (error) {
    elements.certificateEditorError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

export async function deleteSelectedCertificate(): Promise<void> {
  const selected = state.certificateMaterials.find((item) => item.id === state.selectedCertificateID);
  if (!selected) return;
  if (!await confirmDangerAction({ title: "Delete certificate material", message: `Delete ${selected.id}?`, confirmLabel: "Delete" })) return;
  try {
    await deleteCertificateMaterial(selected.id);
    state.selectedCertificateID = null;
    setStatus(`Certificate material ${selected.id} deleted`);
    window.dispatchEvent(new Event(certificatesChangedEvent));
  } catch (error) { setStatus(error instanceof Error ? error.message : String(error)); }
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  for (let offset = 0; offset < bytes.length; offset += 0x8000) binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
  return btoa(binary);
}
