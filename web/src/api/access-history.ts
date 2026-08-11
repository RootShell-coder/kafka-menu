import { loadJSON } from "./request";
import type { GroupResponse, PermissionRow, RoleBindingRow, RoleResponse } from "./types";

export interface AccessRoleVersionRow {
  version: number;
  name: string;
  description: string;
  permissions: PermissionRow[];
  recorded_at: string;
}

export interface AccessGroupVersionRow {
  version: number;
  name: string;
  description: string;
  role_bindings: RoleBindingRow[];
  recorded_at: string;
}

export interface AccessRoleVersionsResponse {
  server_time: string;
  versions: AccessRoleVersionRow[];
  total: number;
}

export interface AccessGroupVersionsResponse {
  server_time: string;
  versions: AccessGroupVersionRow[];
  total: number;
}

export function loadAccessRoleVersions(id: string, signal?: AbortSignal): Promise<AccessRoleVersionsResponse> {
  return loadJSON<AccessRoleVersionsResponse>(`/api/v1/access/roles/${encodeURIComponent(id)}/versions`, signal);
}

export function loadAccessGroupVersions(id: string, signal?: AbortSignal): Promise<AccessGroupVersionsResponse> {
  return loadJSON<AccessGroupVersionsResponse>(`/api/v1/access/groups/${encodeURIComponent(id)}/versions`, signal);
}

export function restoreAccessRoleVersion(id: string, version: number, confirmation: string, signal?: AbortSignal): Promise<RoleResponse> {
  return loadJSON<RoleResponse>(`/api/v1/access/roles/${encodeURIComponent(id)}/versions/${version}/restore`, signal, {
    method: "POST",
    body: JSON.stringify({ confirmation }),
  });
}

export function restoreAccessGroupVersion(id: string, version: number, confirmation: string, signal?: AbortSignal): Promise<GroupResponse> {
  return loadJSON<GroupResponse>(`/api/v1/access/groups/${encodeURIComponent(id)}/versions/${version}/restore`, signal, {
    method: "POST",
    body: JSON.stringify({ confirmation }),
  });
}
