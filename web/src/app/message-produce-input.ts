import type { ProduceMessageRequest } from "../api/types";

export type ProduceEncoding = "utf8" | "json" | "base64";

interface BatchInput {
  key?: string; value?: string; partition?: number; timestamp?: string; headers?: Record<string, string>;
}

export interface SingleProduceInput {
  key: string; value: string; headers: string; partition: string; timestamp: string;
}

export function buildSingleProduceRequest(topic: string, encoding: ProduceEncoding, input: SingleProduceInput): ProduceMessageRequest {
  const request: ProduceMessageRequest = {
    topic,
    key_base64: encodedValue(input.key, encoding, "key"),
    value_base64: encodedValue(input.value, encoding, "value"),
    headers: parseHeaders(input.headers, encoding),
  };
  const partition = optionalPartition(input.partition);
  if (partition !== undefined) request.partition = partition;
  if (input.timestamp) request.timestamp = parsedTimestamp(input.timestamp);
  return request;
}

export function buildBatchProduceRequests(topic: string, encoding: ProduceEncoding, source: string): ProduceMessageRequest[] {
  let parsed: unknown;
  try { parsed = JSON.parse(source); } catch { throw new Error("Batch records must be a valid JSON array"); }
  if (!Array.isArray(parsed) || parsed.length < 1 || parsed.length > 100) throw new Error("Batch must contain between 1 and 100 records");
  return parsed.map((raw, index) => batchRequest(topic, encoding, raw, index));
}

export function produceRequestSummary(message: ProduceMessageRequest): string {
  const headerNames = (message.headers ?? []).map((header) => header.key).sort();
  const partition = message.partition === undefined ? "automatic partition" : `partition ${message.partition}`;
  return `${partition}; key ${base64Bytes(message.key_base64)} B; value ${base64Bytes(message.value_base64)} B; headers ${headerNames.length ? headerNames.join(", ") : "none"}${message.timestamp ? `; timestamp ${message.timestamp}` : ""}`;
}

function batchRequest(topic: string, encoding: ProduceEncoding, raw: unknown, index: number): ProduceMessageRequest {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new Error(`Record ${index + 1} must be an object`);
  const input = raw as BatchInput;
  if (input.key !== undefined && typeof input.key !== "string") throw new Error(`Record ${index + 1} key must be a string`);
  if (input.value !== undefined && typeof input.value !== "string") throw new Error(`Record ${index + 1} value must be a string`);
  const request: ProduceMessageRequest = {
    topic,
    key_base64: encodedValue(input.key ?? "", encoding, `record ${index + 1} key`),
    value_base64: encodedValue(input.value ?? "", encoding, `record ${index + 1} value`),
    headers: objectHeaders(input.headers, encoding, index),
  };
  if (input.partition !== undefined) {
    if (!Number.isInteger(input.partition) || input.partition < 0) throw new Error(`Record ${index + 1} partition must be zero or greater`);
    request.partition = input.partition;
  }
  if (input.timestamp !== undefined) {
    if (typeof input.timestamp !== "string" || Number.isNaN(Date.parse(input.timestamp))) throw new Error(`Record ${index + 1} timestamp must be RFC3339`);
    request.timestamp = input.timestamp;
  }
  return request;
}

function parseHeaders(value: string, encoding: ProduceEncoding): { key: string; value_base64: string }[] {
  if (!value.trim()) return [];
  let parsed: unknown;
  try { parsed = JSON.parse(value); } catch { throw new Error("Headers must be a JSON object"); }
  return objectHeaders(parsed, encoding);
}

function objectHeaders(value: unknown, encoding: ProduceEncoding, recordIndex?: number): { key: string; value_base64: string }[] {
  if (value === undefined) return [];
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error(`${recordIndex === undefined ? "Headers" : `Record ${recordIndex + 1} headers`} must be an object`);
  return Object.entries(value as Record<string, unknown>).map(([key, headerValue]) => {
    if (!key.trim() || typeof headerValue !== "string") throw new Error("Header names must be non-empty and values must be strings");
    return { key, value_base64: encodedValue(headerValue, encoding === "json" ? "utf8" : encoding, `header ${key}`) };
  });
}

function optionalPartition(value: string): number | undefined {
  if (!value.trim()) return undefined;
  const partition = Number(value);
  if (!Number.isInteger(partition) || partition < 0) throw new Error("Partition must be zero or greater");
  return partition;
}

function encodedValue(value: string, encoding: ProduceEncoding, field: string): string {
  if (value === "") return "";
  if (encoding === "base64") {
    try { atob(value); } catch { throw new Error(`${field} is not valid base64`); }
    return value;
  }
  if (encoding === "json") {
    try { JSON.parse(value); } catch { throw new Error(`${field} is not valid JSON`); }
  }
  const bytes = new TextEncoder().encode(value);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
}

function parsedTimestamp(value: string): string {
  const timestamp = new Date(value);
  if (Number.isNaN(timestamp.getTime())) throw new Error("Timestamp is invalid");
  return timestamp.toISOString();
}

function base64Bytes(value?: string): number { return value ? atob(value).length : 0; }
