import { loadJSON } from "./request";
import { sendRequest } from "./request";
import type { PlatformEndpointKind, PlatformEndpointMutation, PlatformEndpointRow, PlatformEndpointsResponse } from "./platform-endpoint-types";

export function loadPlatformEndpoints(kind: PlatformEndpointKind, signal?: AbortSignal): Promise<PlatformEndpointsResponse> {
  return loadJSON(`/api/v1/platform/endpoints?kind=${encodeURIComponent(kind)}`, signal);
}

export function selectPlatformEndpoint(id: string, signal?: AbortSignal): Promise<PlatformEndpointRow> {
  return loadJSON(`/api/v1/platform/endpoints/${encodeURIComponent(id)}/select`, signal, { method: "POST", body: "{}" });
}

export function createPlatformEndpoint(request: PlatformEndpointMutation, signal?: AbortSignal): Promise<PlatformEndpointRow> {
  return loadJSON("/api/v1/platform/endpoints", signal, { method: "POST", body: JSON.stringify(request) });
}

export function updatePlatformEndpoint(id: string, request: PlatformEndpointMutation, signal?: AbortSignal): Promise<PlatformEndpointRow> {
  return loadJSON(`/api/v1/platform/endpoints/${encodeURIComponent(id)}`, signal, { method: "PUT", body: JSON.stringify(request) });
}

export async function deletePlatformEndpoint(id: string, confirmation: string, signal?: AbortSignal): Promise<void> {
  await sendRequest(`/api/v1/platform/endpoints/${encodeURIComponent(id)}`, signal, {
    method: "DELETE", body: JSON.stringify({ confirmation }),
  });
}
