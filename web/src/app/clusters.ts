import { loadClusters, testClusterConnection } from "../api/client";
import type { ClusterRow } from "../api/types";
import { connectionMessage } from "./cluster-connection";
import { refreshClusterMembers, resetClusterMembers } from "./cluster-members";
import { render, renderResourceTable, setStatus } from "./render";
import { state } from "./state";

export async function refreshClusters(): Promise<void> {
  resetClusters();
  const abort = new AbortController();
  state.clustersAbort = abort;
  state.clustersState = "loading";
  state.clustersError = "";
  renderResourceTable();

  try {
    const response = await loadClusters(abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.clusters = response.clusters ?? [];
    state.supportedKafkaVersions = response.supported_kafka_versions ?? [];
    state.selectedClusterID = state.clusters.find((cluster) => cluster.active)?.id ?? state.clusters[0]?.id ?? null;
    state.clustersState = "ready";
    state.clustersError = "";
    renderResourceTable();
    void refreshClusterConnections(state.clusters);
    if (state.selectedClusterID) void refreshClusterMembers(state.selectedClusterID);
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.clusters = [];
    state.supportedKafkaVersions = [];
    state.selectedClusterID = null;
    state.clustersState = "error";
    state.clustersError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.clustersAbort === abort) {
      state.clustersAbort = null;
    }
  }
}

export async function refreshClusterTest(id: string): Promise<void> {
  if (state.clusterTestAbort) {
    state.clusterTestAbort.abort();
  }
  clearCheckingStatuses();
  const abort = new AbortController();
  state.clusterTestAbort = abort;
  state.selectedClusterID = id;
  state.clusterTestMetrics = [];
  state.clusterTestState = "loading";
  state.clusterTestError = "";
  state.clusterConnections[id] = { state: "loading", error: "" };
  render();

  try {
    const response = await testClusterConnection(id, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.clusterTestMetrics = response.overview ?? [];
    state.clusterTestState = response.error_message || !response.success ? "error" : "ready";
    state.clusterTestError = response.error_message ?? "";
    state.clusterConnections[id] = { state: state.clusterTestState, error: state.clusterTestError };
    if (state.clusterTestState === "error") {
      setStatus(`Cluster ${clusterName(id)} is offline. ${connectionMessage(state.clusterTestError)}`);
    } else {
      setStatus(`Cluster ${clusterName(id)} is online`);
    }
    render();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.clusterTestMetrics = [];
    state.clusterTestState = "error";
    state.clusterTestError = errorMessage(error);
    state.clusterConnections[id] = { state: "error", error: state.clusterTestError };
    setStatus(`Cluster ${clusterName(id)} is offline. ${connectionMessage(state.clusterTestError)}`);
    render();
  } finally {
    if (state.clusterTestAbort === abort) {
      state.clusterTestAbort = null;
    }
  }
}

export async function refreshActiveClusterConnection(): Promise<void> {
  const cluster = state.data?.active_cluster;
  if (!cluster || state.clusterTestAbort) return;

  const abort = new AbortController();
  state.clusterTestAbort = abort;
  state.clusterConnections[cluster.id] = { state: "loading", error: "" };
  render();

  try {
    const response = await testClusterConnection(cluster.id, abort.signal);
    if (abort.signal.aborted) return;
    const connectionState = response.error_message || !response.success ? "error" : "ready";
    const error = response.error_message ?? "";
    state.clusterConnections[cluster.id] = { state: connectionState, error };
    if (connectionState === "error") {
      setStatus(`Cluster ${cluster.name || cluster.id} is offline. ${connectionMessage(error)}`);
    }
    render();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    const message = errorMessage(error);
    state.clusterConnections[cluster.id] = { state: "error", error: message };
    setStatus(`Cluster ${cluster.name || cluster.id} is offline. ${connectionMessage(message)}`);
    render();
  } finally {
    if (state.clusterTestAbort === abort) state.clusterTestAbort = null;
  }
}

export function resetClusters(): void {
  if (state.clustersAbort) {
    state.clustersAbort.abort();
  }
  if (state.clusterTestAbort) {
    state.clusterTestAbort.abort();
  }
  state.clustersAbort = null;
  state.clusterTestAbort = null;
  state.clusters = [];
  state.selectedClusterID = null;
  state.clusterTestMetrics = [];
  state.clustersState = "idle";
  state.clusterTestState = "idle";
  state.clustersError = "";
  state.clusterTestError = "";
  state.clusterConnections = {};
  resetClusterMembers();
}

async function refreshClusterConnections(clusters: ClusterRow[]): Promise<void> {
  if (state.clusterTestAbort) {
    state.clusterTestAbort.abort();
  }
  const abort = new AbortController();
  state.clusterTestAbort = abort;
  state.clusterConnections = {};
  const enabled = clusters.filter((cluster) => cluster.enabled);
  for (const cluster of clusters) {
    state.clusterConnections[cluster.id] = { state: cluster.enabled ? "loading" : "idle", error: "" };
  }
  if (state.selectedClusterID) {
    state.clusterTestState = state.clusterConnections[state.selectedClusterID]?.state ?? "idle";
    state.clusterTestError = "";
    state.clusterTestMetrics = [];
  }
  render();

  let next = 0;
  const worker = async (): Promise<void> => {
    while (!abort.signal.aborted) {
      const cluster = enabled[next++];
      if (!cluster) {
        return;
      }
      try {
        const response = await testClusterConnection(cluster.id, abort.signal);
        if (abort.signal.aborted) {
          return;
        }
        const connectionState = response.error_message || !response.success ? "error" : "ready";
        const error = response.error_message ?? "";
        state.clusterConnections[cluster.id] = { state: connectionState, error };
        if (cluster.id === state.selectedClusterID) {
          state.clusterTestMetrics = response.overview ?? [];
          state.clusterTestState = connectionState;
          state.clusterTestError = error;
          if (connectionState === "error") {
            setStatus(`Cluster ${cluster.name || cluster.id} is offline. ${connectionMessage(error)}`);
          }
        }
        render();
      } catch (error) {
        if (error instanceof DOMException && error.name === "AbortError") {
          return;
        }
        const message = errorMessage(error);
        state.clusterConnections[cluster.id] = { state: "error", error: message };
        if (cluster.id === state.selectedClusterID) {
          state.clusterTestMetrics = [];
          state.clusterTestState = "error";
          state.clusterTestError = message;
          setStatus(`Cluster ${cluster.name || cluster.id} is offline. ${connectionMessage(message)}`);
        }
        render();
      }
    }
  };

  try {
    await Promise.all(Array.from({ length: Math.min(3, enabled.length) }, () => worker()));
  } finally {
    if (state.clusterTestAbort === abort) {
      state.clusterTestAbort = null;
    }
  }
}

function clusterName(id: string): string {
  const cluster = state.clusters.find((item) => item.id === id);
  return cluster?.name || id;
}

function clearCheckingStatuses(): void {
  for (const [id, connection] of Object.entries(state.clusterConnections)) {
    if (connection.state === "loading") {
      state.clusterConnections[id] = { state: "idle", error: "" };
    }
  }
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
