import { loadCertificateMaterials } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";

export async function refreshCertificates(): Promise<void> {
  state.certificatesAbort?.abort();
  const abort = new AbortController();
  state.certificatesAbort = abort;
  state.certificatesState = "loading";
  state.certificatesError = "";
  renderResourceTable();
  try {
    const response = await loadCertificateMaterials(abort.signal);
    if (abort.signal.aborted) return;
    state.certificateMaterials = response.materials ?? [];
    state.selectedCertificateID = state.certificateMaterials[0]?.id ?? null;
    state.certificatesState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.certificateMaterials = [];
    state.selectedCertificateID = null;
    state.certificatesState = "error";
    state.certificatesError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.certificatesAbort === abort) state.certificatesAbort = null;
    renderResourceTable();
  }
}
