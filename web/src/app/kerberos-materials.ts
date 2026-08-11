import { loadKerberosMaterials } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";

export async function refreshKerberosMaterials(): Promise<void> {
  state.kerberosMaterialsAbort?.abort();
  const abort = new AbortController();
  state.kerberosMaterialsAbort = abort;
  state.kerberosMaterialsState = "loading";
  state.kerberosMaterialsError = "";
  renderResourceTable();
  try {
    const response = await loadKerberosMaterials(abort.signal);
    if (abort.signal.aborted) return;
    state.kerberosMaterials = response.materials ?? [];
    state.selectedKerberosMaterialID = state.kerberosMaterials[0]?.id ?? null;
    state.kerberosMaterialsState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.kerberosMaterials = [];
    state.selectedKerberosMaterialID = null;
    state.kerberosMaterialsState = "error";
    state.kerberosMaterialsError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.kerberosMaterialsAbort === abort) state.kerberosMaterialsAbort = null;
    renderResourceTable();
  }
}
