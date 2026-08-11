import { selectCluster } from "../api/client";
import { confirmDangerAction } from "./confirm";
import { setStatus } from "./render";
import { state } from "./state";

export async function selectSessionCluster(): Promise<boolean> {
  const cluster = state.clusters.find((row) => row.id === state.selectedClusterID);
  if (!cluster || cluster.active || !cluster.enabled) {
    return false;
  }
  const confirmed = await confirmDangerAction({
    title: "Select cluster",
    message: `Switch your Kafka, Schema Registry and ksqlDB session context to ${cluster.name || cluster.id}?`,
    confirmLabel: "Select",
  });
  if (!confirmed) {
    return false;
  }
  try {
    const response = await selectCluster(cluster.id);
    setStatus(`Cluster ${response.cluster.name || response.cluster.id} selected for this session`);
    return true;
  } catch (error) {
    setStatus(error instanceof Error ? error.message : String(error));
    return false;
  }
}
