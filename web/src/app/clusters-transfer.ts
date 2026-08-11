import { exportClusters, importClusters } from "../api/client";
import type { ClusterRequest, ClusterRow, PlatformEndpointExport, PlatformEndpointKind } from "../api/types";
import { normalizeSASLMechanism } from "./cluster-options";
import { confirmDangerAction } from "./confirm";
import { clustersChangedEvent } from "./events";
import { setStatus } from "./render";
import { state } from "./state";

export async function exportClusterSettings(): Promise<void> {
  try {
    const response = await exportClusters();
    const blob = new Blob([JSON.stringify({ clusters: response.clusters }, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = `kafkamenu-clusters-${new Date().toISOString().slice(0, 10)}.json`;
    link.click();
    URL.revokeObjectURL(url);
    setStatus(`Exported ${response.total} clusters and normalized endpoints without credentials`);
  } catch (error) {
    setStatus(errorMessage(error));
  }
}

export function chooseClusterImport(): void {
  const input = document.createElement("input");
  input.type = "file";
  input.accept = "application/json,.json";
  input.addEventListener("change", () => {
    const file = input.files?.[0];
    if (file) void importClusterFile(file);
  });
  input.click();
}

async function importClusterFile(file: File): Promise<void> {
  try {
    const clusters = parseClusterImport(await file.text());
    const confirmed = await confirmDangerAction({
      title: "Import clusters",
      message: `Import ${clusters.length} cluster settings and normalized endpoints? Existing IDs will be updated. Credentials are not accepted by this format.`,
      confirmLabel: "Import",
    });
    if (!confirmed) return;
    const response = await importClusters(clusters);
    setStatus(`Imported ${response.imported} clusters`);
    window.dispatchEvent(new Event(clustersChangedEvent));
  } catch (error) {
    setStatus(errorMessage(error));
  }
}

function parseClusterImport(value: string): ClusterRequest[] {
  const parsed = JSON.parse(value) as { clusters?: unknown } | unknown[];
  const rows = Array.isArray(parsed) ? parsed : parsed.clusters;
  if (!Array.isArray(rows) || rows.length === 0) {
    throw new Error("Import file must contain a non-empty clusters array.");
  }
  return rows.map((row, index) => normalizeImportedCluster(row, index));
}

function normalizeImportedCluster(value: unknown, index: number): ClusterRequest {
  if (!value || typeof value !== "object") throw new Error(`Cluster at index ${index} is not an object.`);
  const row = value as Partial<ClusterRow>;
  const mechanism = normalizeSASLMechanism(String(row.sasl_mechanism ?? ""));
  if (mechanism === null) throw new Error(`Cluster at index ${index} has unsupported SASL mechanism ${String(row.sasl_mechanism)}.`);
  const request: ClusterRequest = {
    id: String(row.id ?? "").trim(), name: String(row.name ?? "").trim(),
    bootstrap_servers: Array.isArray(row.bootstrap_servers) ? row.bootstrap_servers.map(String).map((item) => item.trim()).filter(Boolean) : [],
    tls_enabled: Boolean(row.tls_enabled), tls_server_name: String(row.tls_server_name ?? "").trim(), tls_min_version: String(row.tls_min_version ?? "").trim(),
    sasl_mechanism: mechanism, kafka_version: String(row.kafka_version ?? "").trim(),
    client_id: String(row.client_id ?? "").trim(), rack_id: String(row.rack_id ?? "").trim(),
    metadata_refresh_ms: finiteNonNegative(row.metadata_refresh_ms), metadata_retry_max: finiteNonNegative(row.metadata_retry_max), metadata_backoff_ms: finiteNonNegative(row.metadata_backoff_ms),
    dial_timeout_ms: finiteNonNegative(row.dial_timeout_ms), read_timeout_ms: finiteNonNegative(row.read_timeout_ms), write_timeout_ms: finiteNonNegative(row.write_timeout_ms),
    produce_required_acks: String(row.produce_required_acks ?? "").trim(), produce_idempotence: String(row.produce_idempotence ?? "").trim(),
    produce_retry_max: finiteNonNegative(row.produce_retry_max), produce_retry_backoff_ms: finiteNonNegative(row.produce_retry_backoff_ms),
    produce_compression: String(row.produce_compression ?? "").trim(), produce_partitioner: String(row.produce_partitioner ?? "").trim(),
    produce_max_record_bytes: finiteNonNegative(row.produce_max_record_bytes), produce_max_request_bytes: finiteNonNegative(row.produce_max_request_bytes),
    platform_endpoints: normalizePlatformEndpoints(row.platform_endpoints, index),
    description: String(row.description ?? "").trim(), readonly: row.readonly !== false, enabled: row.enabled !== false,
  };
  if (!request.id || !request.name || request.bootstrap_servers.length === 0) throw new Error(`Cluster at index ${index} requires id, name and bootstrap_servers.`);
  if (!request.kafka_version || !state.supportedKafkaVersions.includes(request.kafka_version)) throw new Error(`Cluster at index ${index} requires a Kafka version supported by this application.`);
  return request;
}

function normalizePlatformEndpoints(value: unknown, clusterIndex: number): PlatformEndpointExport[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.length > 100) throw new Error(`Cluster at index ${clusterIndex} has an invalid platform_endpoints array.`);
  const ids = new Set<string>();
  return value.map((item, endpointIndex) => {
    if (!item || typeof item !== "object") throw new Error(`Endpoint ${endpointIndex} in cluster ${clusterIndex} is not an object.`);
    const row = item as Partial<PlatformEndpointExport> & Record<string, unknown>;
    for (const secretKey of ["credential", "credential_ref", "password", "bearer_token"]) {
      if (secretKey in row) throw new Error(`Endpoint ${endpointIndex} in cluster ${clusterIndex} contains forbidden credential data.`);
    }
    const id = String(row.id ?? "").trim();
    const kind = String(row.kind ?? "") as PlatformEndpointKind;
    const name = String(row.name ?? "").trim();
    const url = normalizedEndpointURL(String(row.url ?? ""), clusterIndex, endpointIndex);
    if (!id || ids.has(id) || !["schema_registry", "ksqldb", "kafka_connect"].includes(kind) || !name) {
      throw new Error(`Endpoint ${endpointIndex} in cluster ${clusterIndex} has invalid identity fields.`);
    }
    ids.add(id);
    const requestTimeout = boundedInteger(row.request_timeout_ms, 100, 120000);
    const rowLimit = boundedInteger(row.row_limit, 1, 500);
    const byteLimit = boundedInteger(row.byte_limit, 1024, 33554432);
    const taskLogTemplate = normalizedTaskLogTemplate(row.task_log_url_template, kind, clusterIndex, endpointIndex);
    return { id, kind, name, url, enabled: row.enabled !== false, default: row.default === true, request_timeout_ms: requestTimeout, row_limit: rowLimit, byte_limit: byteLimit, task_log_url_template: taskLogTemplate || undefined };
  });
}

function normalizedTaskLogTemplate(value: unknown, kind: PlatformEndpointKind, clusterIndex: number, endpointIndex: number): string {
  const template = String(value ?? "").trim();
  if (!template) return "";
  if (kind !== "kafka_connect" || template.length > 2048 || !template.includes("{connector}") || !template.includes("{task}")) {
    throw new Error(`Endpoint ${endpointIndex} in cluster ${clusterIndex} has an invalid Kafka Connect task log URL template.`);
  }
  normalizedEndpointURL(template.replaceAll("{connector}", "connector").replaceAll("{task}", "0"), clusterIndex, endpointIndex);
  return template;
}

function normalizedEndpointURL(value: string, clusterIndex: number, endpointIndex: number): string {
  try {
    const parsed = new URL(value);
    if (!["http:", "https:"].includes(parsed.protocol) || parsed.username || parsed.password) throw new Error();
    return parsed.toString().replace(/\/$/, "");
  } catch {
    throw new Error(`Endpoint ${endpointIndex} in cluster ${clusterIndex} requires an HTTP(S) URL without credentials.`);
  }
}

function boundedInteger(value: unknown, minimum: number, maximum: number): number {
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < minimum || parsed > maximum) throw new Error(`Endpoint limit must be between ${minimum} and ${maximum}.`);
  return parsed;
}

function finiteNonNegative(value: unknown): number {
  const parsed = Number(value ?? 0);
  return Number.isFinite(parsed) && parsed >= 0 ? Math.trunc(parsed) : 0;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
