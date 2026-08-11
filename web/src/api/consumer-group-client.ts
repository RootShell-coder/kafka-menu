import type {
  ConsumerGroupDetailResponse,
  ConsumerGroupsResponse,
  ConsumerOffsetDeletePreviewResponse,
  ConsumerOffsetResetPreviewResponse,
  ConsumerOffsetResetRequest,
  DurableOperationResponse,
  GroupOffsetsResponse,
} from "./types";
import { listQuery, type ListPageParams } from "./pagination";
import { loadJSON } from "./request";

export interface ConsumerGroupListParams extends Omit<ListPageParams, "fields" | "timeoutMs"> {
  topic?: string;
}

export function previewConsumerOffsetReset(groupID: string, request: ConsumerOffsetResetRequest, signal?: AbortSignal): Promise<ConsumerOffsetResetPreviewResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offset-reset/preview`, signal, { method: "POST", body: JSON.stringify(request) });
}

export function applyConsumerOffsetReset(groupID: string, previewToken: string, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offset-reset/apply`, signal, mutation(idempotencyKey, { preview_token: previewToken, confirmation }));
}

export function deleteConsumerOffset(groupID: string, topic: string, partition: number, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offset`, signal, { method: "DELETE", headers: idempotencyHeaders(idempotencyKey), body: JSON.stringify({ topic, partition, confirmation }) });
}

export function previewConsumerOffsetDelete(groupID: string, topic: string, partition: number, signal?: AbortSignal): Promise<ConsumerOffsetDeletePreviewResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offset-delete/preview`, signal, { method: "POST", body: JSON.stringify({ topic, partition }) });
}

export function applyConsumerOffsetDelete(groupID: string, previewToken: string, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offset-delete/apply`, signal, mutation(idempotencyKey, { preview_token: previewToken, confirmation }));
}

export function deleteKafkaConsumerGroup(groupID: string, confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}`, signal, { method: "DELETE", headers: idempotencyHeaders(idempotencyKey), body: JSON.stringify({ confirmation }) });
}

export function removeConsumerGroupMembers(groupID: string, groupInstanceIDs: string[], confirmation: string, idempotencyKey: string, signal?: AbortSignal): Promise<DurableOperationResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/members/remove`, signal, mutation(idempotencyKey, { group_instance_ids: groupInstanceIDs, confirmation }));
}

export function loadConsumerGroups(params: ConsumerGroupListParams, signal?: AbortSignal): Promise<ConsumerGroupsResponse> {
  const query = new URLSearchParams({ page_size: String(params.pageSize), filter: params.filter, sort: params.sort, order: params.order });
  if (params.topic) query.set("topic", params.topic);
  if (params.pageToken) query.set("page_token", params.pageToken);
  return loadJSON(`/api/v1/consumer-groups?${query}`, signal);
}

export function loadConsumerGroupDetail(groupID: string, signal?: AbortSignal): Promise<ConsumerGroupDetailResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}`, signal);
}

export function loadConsumerGroupOffsets(groupID: string, params: ListPageParams, signal?: AbortSignal): Promise<GroupOffsetsResponse> {
  return loadJSON(`/api/v1/consumer-groups/${encodeURIComponent(groupID)}/offsets?${listQuery(params)}`, signal);
}

function mutation(idempotencyKey: string, body: unknown): RequestInit {
  return { method: "POST", headers: idempotencyHeaders(idempotencyKey), body: JSON.stringify(body) };
}

function idempotencyHeaders(idempotencyKey: string): Record<string, string> {
  return { "Idempotency-Key": idempotencyKey };
}
