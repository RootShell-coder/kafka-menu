import type {
  DeleteRecordsPartitionRequest,
  DeleteRecordsResponse,
} from "./types";
import type {
  MessagesResponse,
  ProduceMessageBatchResponse,
  ProduceMessageRequest,
  ProduceMessageResponse,
  ProducePreviewResponse,
  ProduceSchemaSelection,
} from "./message-types";
import { loadJSON } from "./request";

export interface ReadMessagesParams {
  topic: string;
  partition: number;
  start?: "oldest" | "latest" | "offset" | "timestamp";
  offset: number;
  timestamp?: string;
  limit: number;
  maxBytes: number;
  decode: "base64" | "utf8" | "json";
  rawAvroTopicPattern?: string;
  rawKeySubject?: string;
  rawKeyVersion?: number;
  rawValueSubject?: string;
  rawValueVersion?: number;
  filterKey?: string;
  filterHeader?: string;
  filterHeaderValue?: string;
  filterJSONField?: "key" | "value";
  filterJSONPath?: string;
  filterJSONValue?: string;
  unmask?: boolean;
}

export async function loadMessages(params: ReadMessagesParams, signal?: AbortSignal): Promise<MessagesResponse> {
  const query = new URLSearchParams({
    topic: params.topic,
    partition: String(params.partition),
    start: params.start ?? "offset",
    offset: String(params.offset),
    limit: String(params.limit),
    max_bytes: String(params.maxBytes),
    decode: params.decode,
  });
  if (params.timestamp) query.set("timestamp", params.timestamp);
  if (params.rawAvroTopicPattern) query.set("raw_avro_topic_pattern", params.rawAvroTopicPattern);
  if (params.rawKeySubject) { query.set("raw_key_subject", params.rawKeySubject); query.set("raw_key_version", String(params.rawKeyVersion)); }
  if (params.rawValueSubject) { query.set("raw_value_subject", params.rawValueSubject); query.set("raw_value_version", String(params.rawValueVersion)); }
  if (params.filterKey) query.set("filter_key", params.filterKey);
  if (params.filterHeader) query.set("filter_header", params.filterHeader);
  if (params.filterHeaderValue) query.set("filter_header_value", params.filterHeaderValue);
  if (params.filterJSONField) query.set("filter_json_field", params.filterJSONField);
  if (params.filterJSONPath) query.set("filter_json_path", params.filterJSONPath);
  if (params.filterJSONValue) query.set("filter_json_value", params.filterJSONValue);
  if (params.unmask) query.set("unmask", "true");
  return loadJSON<MessagesResponse>(`/api/v1/messages?${query}`, signal);
}

export async function produceMessage(request: ProduceMessageRequest, idempotencyKey: string, signal?: AbortSignal): Promise<ProduceMessageResponse> {
  return loadJSON<ProduceMessageResponse>("/api/v1/messages", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify(request) });
}

export async function produceMessageBatch(messages: ProduceMessageRequest[], idempotencyKey: string, signal?: AbortSignal): Promise<ProduceMessageBatchResponse> {
  return loadJSON<ProduceMessageBatchResponse>("/api/v1/messages/batch", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ messages }) });
}

export async function previewProduceMessages(messages: ProduceMessageRequest[], keySchema?: ProduceSchemaSelection, valueSchema?: ProduceSchemaSelection, signal?: AbortSignal): Promise<ProducePreviewResponse> {
  return loadJSON<ProducePreviewResponse>("/api/v1/messages/produce/preview", signal, { method: "POST", body: JSON.stringify({ messages, key_schema: keySchema, value_schema: valueSchema }) });
}

export async function previewDeleteRecords(topic: string, partitions: DeleteRecordsPartitionRequest[], signal?: AbortSignal): Promise<DeleteRecordsResponse> {
  return loadJSON<DeleteRecordsResponse>("/api/v1/messages/delete-records/preview", signal, { method: "POST", body: JSON.stringify({ topic, partitions }) });
}

export async function applyDeleteRecords(previewToken: string, confirmTopic: string, idempotencyKey: string, signal?: AbortSignal): Promise<DeleteRecordsResponse> {
  return loadJSON<DeleteRecordsResponse>("/api/v1/messages/delete-records/apply", signal, { method: "POST", headers: mutationHeaders(idempotencyKey), body: JSON.stringify({ preview_token: previewToken, confirm_topic: confirmTopic }) });
}

function mutationHeaders(idempotencyKey: string): Record<string, string> | undefined {
  return idempotencyKey ? { "Idempotency-Key": idempotencyKey } : undefined;
}
