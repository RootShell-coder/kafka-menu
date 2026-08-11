import { loadJSON, sendRequest } from "./request";
import type {
  KSQLPushComplete,
  KSQLPushEvent,
  KSQLQueryRequest,
  KSQLQueryRunResponse,
  KSQLStatementPreviewResponse,
  KSQLStatementResponse,
} from "./ksqldb-types";

export async function runKSQLPullQuery(request: KSQLQueryRequest, signal?: AbortSignal): Promise<KSQLQueryRunResponse> {
  return loadJSON<KSQLQueryRunResponse>("/api/v1/ksqldb/pull-query", signal, { method: "POST", body: JSON.stringify(request) });
}

export async function previewKSQLStatement(sql: string, signal?: AbortSignal): Promise<KSQLStatementPreviewResponse> {
  return loadJSON<KSQLStatementPreviewResponse>("/api/v1/ksqldb/statements/preview", signal, { method: "POST", body: JSON.stringify({ sql, confirmation: "" }) });
}

export async function executeKSQLStatement(sql: string, confirmation: string, signal?: AbortSignal): Promise<KSQLStatementResponse> {
  return loadJSON<KSQLStatementResponse>("/api/v1/ksqldb/statements", signal, { method: "POST", body: JSON.stringify({ sql, confirmation }) });
}

export async function terminateKSQLQuery(id: string, confirmation: string, signal?: AbortSignal): Promise<void> {
  await loadJSON(`/api/v1/ksqldb/queries/${encodeURIComponent(id)}/terminate`, signal, { method: "POST", body: JSON.stringify({ confirmation }) });
}

export async function streamKSQLPushQuery(
  request: KSQLQueryRequest,
  handlers: { data: (event: KSQLPushEvent) => void; complete: (event: KSQLPushComplete) => void; error: (message: string) => void },
  waitUntilResumed: () => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  const response = await sendRequest("/api/v1/ksqldb/push-query", signal, { method: "POST", body: JSON.stringify(request) });
  if (!response.body) throw new Error("Streaming response body is unavailable");
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    await waitUntilResumed();
    const chunk = await reader.read();
    if (chunk.done) break;
    buffer += decoder.decode(chunk.value, { stream: true });
    const frames = buffer.split("\n\n");
    buffer = frames.pop() ?? "";
    for (const frame of frames) dispatchFrame(frame, handlers);
  }
  if (buffer.trim()) dispatchFrame(buffer, handlers);
}

function dispatchFrame(frame: string, handlers: { data: (event: KSQLPushEvent) => void; complete: (event: KSQLPushComplete) => void; error: (message: string) => void }): void {
  let event = "data";
  let payload = "";
  for (const line of frame.split("\n")) {
    if (line.startsWith("event:")) event = line.slice(6).trim();
    if (line.startsWith("data:")) payload += line.slice(5).trim();
  }
  if (!payload) return;
  const value = JSON.parse(payload) as KSQLPushEvent | KSQLPushComplete | { message?: string };
  if (event === "complete") handlers.complete(value as KSQLPushComplete);
  else if (event === "error") handlers.error((value as { message?: string }).message ?? "ksqlDB stream failed");
  else handlers.data(value as KSQLPushEvent);
}

