import { loadClusterFeatureLevels } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";

export async function refreshClusterFeatureLevels(): Promise<void> {
  resetClusterFeatureLevels();
  const abort = new AbortController(); state.clusterFeatureLevelsAbort = abort; state.clusterFeatureLevelsState = "loading"; renderResourceTable();
  try {
    const response = await loadClusterFeatureLevels(abort.signal);
    if (abort.signal.aborted) return;
    state.clusterFeatureLevels = response.features ?? []; state.clusterFeatureEpoch = response.epoch;
    state.selectedClusterFeatureName = state.clusterFeatureLevels.some((item) => item.name === state.selectedClusterFeatureName) ? state.selectedClusterFeatureName : state.clusterFeatureLevels[0]?.name ?? null;
    state.clusterFeatureLevelsError = response.error_message ?? ""; state.clusterFeatureLevelsState = state.clusterFeatureLevelsError ? "error" : "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.clusterFeatureLevels = []; state.selectedClusterFeatureName = null; state.clusterFeatureLevelsState = "error"; state.clusterFeatureLevelsError = error instanceof Error ? error.message : String(error);
  } finally { if (state.clusterFeatureLevelsAbort === abort) state.clusterFeatureLevelsAbort = null; renderResourceTable(); }
}

export function resetClusterFeatureLevels(): void { state.clusterFeatureLevelsAbort?.abort(); state.clusterFeatureLevelsAbort = null; state.clusterFeatureLevels = []; state.clusterFeatureEpoch = -1; state.selectedClusterFeatureName = null; state.clusterFeatureLevelsState = "idle"; state.clusterFeatureLevelsError = ""; }
