import { loadJSON, sendRequest } from "./request";

export interface AccessSimulationRequest { principal_source: string; principal_id: string; cluster_id: string; resource_name: string; capability: string }
export interface AccessSimulationTrace { role_set_id: string; role_id: string; cluster_patterns?: string[]; resource_patterns?: string[]; matched: boolean; code: string; reason: string }
export interface AccessSimulationResponse { server_time: string; allowed: boolean; code: string; reason: string; capability: string; resource: string; action: string; traces: AccessSimulationTrace[] }

export async function setIdentityPrincipalSuspended(source: string, principalID: string, suspended: boolean, signal?: AbortSignal): Promise<void> {
  const action = suspended ? "suspend" : "activate";
  await sendRequest(`/api/v1/access/principals/${encodeURIComponent(source)}/${encodeURIComponent(principalID)}/${action}`, signal, { method: "POST" });
}

export async function revokeIdentityPrincipalSessions(source: string, principalID: string, signal?: AbortSignal): Promise<number> {
  const response = await loadJSON<{ revoked_sessions: number }>(`/api/v1/access/principals/${encodeURIComponent(source)}/${encodeURIComponent(principalID)}/revoke-sessions`, signal, { method: "POST" });
  return response.revoked_sessions;
}

export async function simulateIdentityPrincipalAccess(request: AccessSimulationRequest, signal?: AbortSignal): Promise<AccessSimulationResponse> {
  return loadJSON<AccessSimulationResponse>("/api/v1/access/simulate", signal, { method: "POST", body: JSON.stringify(request) });
}
