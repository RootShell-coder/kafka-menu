import type { AccessGroupRequest, AccessRoleRequest } from "./types";
import { loadJSON } from "./request";

export interface AccessDiffPrincipal {
  source: string;
  id: string;
}

export interface AccessDiffResponse {
  server_time: string;
  added: string[];
  removed: string[];
  affected_principals: AccessDiffPrincipal[];
  dangerous_expansion: boolean;
  warnings: string[];
}

export function previewAccessRoleDiff(request: AccessRoleRequest, signal?: AbortSignal): Promise<AccessDiffResponse> {
  return loadJSON<AccessDiffResponse>("/api/v1/access/diff/role", signal, {
    method: "POST",
    body: JSON.stringify({ role: request }),
  });
}

export function previewAccessRoleSetDiff(request: AccessGroupRequest, signal?: AbortSignal): Promise<AccessDiffResponse> {
  return loadJSON<AccessDiffResponse>("/api/v1/access/diff/role-set", signal, {
    method: "POST",
    body: JSON.stringify({ role_set: request }),
  });
}
