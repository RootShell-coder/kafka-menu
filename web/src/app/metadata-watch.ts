import type { MetadataSnapshotResponse } from "../api/types";
import { watchMetadata } from "../api/watch";
import { sessionContextInvalidatedEvent } from "./events";
import { renderBackgroundData, renderWatcherStatus, setStatus } from "./render";
import { state } from "./state";
import { screenDataSignature } from "./screen-data-signature";

export function startMetadataWatch(): void {
  stopMetadataWatch();
  state.metadataWatch.state = "connecting";
  state.metadataWatch.errorMessage = "";
  renderWatcherStatus();

  state.metadataWatch.connection = watchMetadata(applyMetadataSnapshot, (message) => {
    state.metadataWatch.state = state.metadataWatch.lastUpdate ? "stale" : "error";
    state.metadataWatch.errorMessage = message;
    setStatus(message);
    renderWatcherStatus();
  }, (invalidation) => {
    state.metadataWatch.state = "stale";
    state.metadataWatch.errorMessage = invalidationMessage(invalidation.reason);
    setStatus(state.metadataWatch.errorMessage);
    renderWatcherStatus();
    window.dispatchEvent(new CustomEvent(sessionContextInvalidatedEvent, { detail: { reason: invalidation.reason } }));
  });
}

function invalidationMessage(reason: string): string {
  switch (reason) {
    case "selection_changed": return "Session cluster changed. Reloading context.";
    case "cluster_unavailable": return "The selected cluster is no longer available. Reloading context.";
    case "cluster_access_revoked": return "Access to the selected cluster was removed. Reloading context.";
    case "session_expired": return "Session expired. Login is required.";
    case "session_ended": return "Session ended.";
    default: return "Session context changed. Reloading context.";
  }
}

export function stopMetadataWatch(): void {
  if (state.metadataWatch.connection) {
    state.metadataWatch.connection.close();
  }
  state.metadataWatch.connection = null;
  state.metadataWatch.state = "idle";
  state.metadataWatch.errorMessage = "";
}

function applyMetadataSnapshot(snapshot: MetadataSnapshotResponse): void {
  if (!state.data) {
    return;
  }
  const before = screenDataSignature();
  state.data.server_time = snapshot.server_time ?? state.data.server_time;
  state.data.metrics = snapshot.metrics ?? state.data.metrics ?? [];
  state.data.active_cluster = snapshot.active_cluster ?? state.data.active_cluster;
  state.data.capabilities = snapshot.capabilities ?? state.data.capabilities;
  state.data.topics = snapshot.topics ?? [];
  state.data.error_message = snapshot.error_message ?? "";
  state.metadataWatch.state = snapshot.error_message ? "stale" : "live";
  state.metadataWatch.lastUpdate = new Date();
  state.metadataWatch.errorMessage = snapshot.error_message ?? "";

  if (before !== screenDataSignature()) renderBackgroundData();
  if (snapshot.error_message) setStatus(snapshot.error_message);
  renderWatcherStatus();
}
