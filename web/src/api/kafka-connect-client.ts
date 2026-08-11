import type { ListPageParams } from "./client";
import type {
  KafkaConnectorsResponse,
  KafkaConnectorTopicsResponse,
  KafkaConnectCatalogDetailResponse,
  KafkaConnectCatalogResponse,
  KafkaConnectConfigPreviewResponse,
  KafkaConnectOffset,
  KafkaConnectOffsetPreviewResponse,
  KafkaConnectOffsetsResponse,
  KafkaConnectPluginsResponse,
  KafkaConnectPluginInstallApplyResponse,
  KafkaConnectPluginInstallPreviewResponse,
  KafkaConnectPluginRemovePreviewResponse,
  KafkaConnectValidation,
  KafkaConnectWorkerResponse,
} from "./kafka-connect-types";
import { loadJSON, uploadJSON } from "./request";

export function loadKafkaConnectors(params: ListPageParams, signal?: AbortSignal): Promise<KafkaConnectorsResponse> {
  return loadJSON(`/api/v1/kafka-connect/connectors?${listQuery(params)}`, signal);
}

export function loadKafkaConnectorTopics(name: string, signal?: AbortSignal): Promise<KafkaConnectorTopicsResponse> {
  return loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/topics`, signal);
}

export function loadKafkaConnectPlugins(signal?: AbortSignal): Promise<KafkaConnectPluginsResponse> {
  return loadJSON("/api/v1/kafka-connect/plugins", signal);
}

export function loadKafkaConnectWorker(signal?: AbortSignal): Promise<KafkaConnectWorkerResponse> {
  return loadJSON("/api/v1/kafka-connect/worker", signal);
}

export function loadKafkaConnectCatalog(params: ListPageParams, signal?: AbortSignal): Promise<KafkaConnectCatalogResponse> {
  return loadJSON(`/api/v1/kafka-connect/catalog?${listQuery(params)}`, signal);
}

export function loadKafkaConnectCatalogPlugin(owner: string, plugin: string, signal?: AbortSignal): Promise<KafkaConnectCatalogDetailResponse> {
  return loadJSON(`/api/v1/kafka-connect/catalog/${encodeURIComponent(owner)}/${encodeURIComponent(plugin)}`, signal);
}

export function previewKafkaConnectPluginInstall(owner: string, plugin: string, version: string, archive: Blob, signal?: AbortSignal, onProgress?: (loaded: number, total: number | null) => void): Promise<KafkaConnectPluginInstallPreviewResponse> {
  const query = new URLSearchParams({ version });
  return uploadJSON(`/api/v1/kafka-connect/catalog/${encodeURIComponent(owner)}/${encodeURIComponent(plugin)}/install/preview?${query}`, archive, signal, onProgress);
}

export function applyKafkaConnectPluginInstall(owner: string, plugin: string, version: string, previewToken: string, confirmation: string, key: string): Promise<KafkaConnectPluginInstallApplyResponse> {
  return loadJSON(`/api/v1/kafka-connect/catalog/${encodeURIComponent(owner)}/${encodeURIComponent(plugin)}/install/apply`, undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ version, preview_token: previewToken, confirmation }) });
}

export function previewKafkaConnectPluginRemove(owner: string, plugin: string, version: string, signal?: AbortSignal): Promise<KafkaConnectPluginRemovePreviewResponse> {
  return loadJSON(`/api/v1/kafka-connect/catalog/${encodeURIComponent(owner)}/${encodeURIComponent(plugin)}/remove/preview`, signal, { method: "POST", body: JSON.stringify({ version }) });
}

export function applyKafkaConnectPluginRemove(owner: string, plugin: string, version: string, previewToken: string, confirmation: string, key: string): Promise<KafkaConnectPluginInstallApplyResponse> {
  return loadJSON(`/api/v1/kafka-connect/catalog/${encodeURIComponent(owner)}/${encodeURIComponent(plugin)}/remove/apply`, undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ version, preview_token: previewToken, confirmation }) });
}

export function loadKafkaConnectorOffsets(name: string, signal?: AbortSignal): Promise<KafkaConnectOffsetsResponse> {
  return loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/offsets`, signal);
}

export function previewKafkaConnectorOffsets(name: string, action: "alter" | "reset", offsets: KafkaConnectOffset[], signal?: AbortSignal): Promise<KafkaConnectOffsetPreviewResponse> {
  return loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/offsets/preview`, signal, { method: "POST", body: JSON.stringify({ action, offsets }) });
}

export async function applyKafkaConnectorOffsets(name: string, previewToken: string, confirmation: string, offsets: KafkaConnectOffset[], key: string): Promise<void> {
  await loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/offsets/apply`, undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ preview_token: previewToken, confirmation, offsets }) });
}

export function validateKafkaConnector(pluginClass: string, config: Record<string, string>, signal?: AbortSignal): Promise<KafkaConnectValidation> {
  return loadJSON("/api/v1/kafka-connect/connectors/draft/validate", signal, { method: "PUT", body: JSON.stringify({ plugin_class: pluginClass, config }) });
}

export async function createKafkaConnector(name: string, config: Record<string, string>, confirmation: string, key: string): Promise<void> {
  await loadJSON("/api/v1/kafka-connect/connectors", undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ name, config, confirmation }) });
}

export function previewKafkaConnectorConfig(name: string, config: Record<string, string>, signal?: AbortSignal): Promise<KafkaConnectConfigPreviewResponse> {
  return loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/config/preview`, signal, { method: "POST", body: JSON.stringify({ config }) });
}

export async function updateKafkaConnector(name: string, config: Record<string, string>, previewToken: string, confirmation: string, key: string): Promise<void> {
  await loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/config`, undefined, { method: "PUT", headers: mutationHeaders(key), body: JSON.stringify({ config, preview_token: previewToken, confirmation }) });
}

export async function deleteKafkaConnector(name: string, confirmation: string, key: string): Promise<void> {
  await loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}`, undefined, { method: "DELETE", headers: mutationHeaders(key), body: JSON.stringify({ confirmation }) });
}

export async function controlKafkaConnector(name: string, action: string, confirmation: string, key: string, includeTasks = false, onlyFailed = false): Promise<void> {
  await loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/actions`, undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ action, confirmation, include_tasks: includeTasks, only_failed: onlyFailed }) });
}

export async function restartKafkaConnectorTask(name: string, task: number, confirmation: string, key: string): Promise<void> {
  await loadJSON(`/api/v1/kafka-connect/connectors/${encodeURIComponent(name)}/tasks/${task}/restart`, undefined, { method: "POST", headers: mutationHeaders(key), body: JSON.stringify({ confirmation }) });
}

function mutationHeaders(idempotencyKey: string): Record<string, string> | undefined {
  return idempotencyKey ? { "Idempotency-Key": idempotencyKey } : undefined;
}

function listQuery(params: ListPageParams): string {
  const query = new URLSearchParams({ page_size: String(params.pageSize), filter: params.filter, sort: params.sort, order: params.order, timeout_ms: String(params.timeoutMs ?? 30000) });
  if (params.pageToken) query.set("page_token", params.pageToken);
  if (params.fields?.length) query.set("fields", params.fields.join(","));
  return query.toString();
}
