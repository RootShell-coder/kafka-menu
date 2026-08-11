import type { AccessGroupRow, AccessRoleRow } from "../api/types";

export interface AccessProfileSummary {
  roleNames: string[];
  permissions: string[];
  scopes: string[];
}

export function summarizeAccessProfile(group: AccessGroupRow, roles: AccessRoleRow[]): AccessProfileSummary {
  const roleByID = new Map(roles.map((role) => [role.id, role]));
  const roleNames: string[] = [];
  const permissions = new Set<string>();
  const scopes = new Set<string>();
  for (const binding of group.role_bindings ?? []) {
    const role = roleByID.get(binding.role_id);
    roleNames.push(role?.name || binding.role_id);
    for (const permission of role?.permissions ?? []) permissions.add(`${permission.resource}:${permission.action}`);
    if (binding.cluster_patterns?.length) scopes.add(`clusters ${binding.cluster_patterns.join(", ")}`);
    if (binding.resource_patterns?.length) scopes.add(`resources ${binding.resource_patterns.join(", ")}`);
  }
  return { roleNames, permissions: [...permissions].sort(), scopes: [...scopes].sort() };
}

export function matchesAccessProfile(group: AccessGroupRow, roles: AccessRoleRow[], query: string): boolean {
  if (!query.trim()) return true;
  const summary = summarizeAccessProfile(group, roles);
  return [group.id, group.name, group.description, ...summary.roleNames, ...summary.permissions, ...summary.scopes]
    .join("\u0000").toLowerCase().includes(query.trim().toLowerCase());
}
