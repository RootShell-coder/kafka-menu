import {
  previewAccessRoleDiff,
  previewAccessRoleSetDiff,
  type AccessDiffResponse,
} from "../api/access-diff";
import type { AccessGroupRequest, AccessRoleRequest } from "../api/types";
import { confirmDangerAction } from "./confirm";

export async function confirmRoleDiff(request: AccessRoleRequest): Promise<boolean> {
  const diff = await previewAccessRoleDiff(request);
  return confirmDiff("role", request.id, diff);
}

export async function confirmRoleSetDiff(request: AccessGroupRequest): Promise<boolean> {
  const diff = await previewAccessRoleSetDiff(request);
  return confirmDiff("Role Set", request.id, diff);
}

function confirmDiff(kind: string, id: string, diff: AccessDiffResponse): Promise<boolean> {
  const normalizedKind = kind.toUpperCase();
  return confirmDangerAction({
    title: `Review ${kind} changes`,
    message: formatDiff(diff),
    confirmLabel: "Save changes",
    requiredText: diff.dangerous_expansion ? `SAVE ${normalizedKind} ${id}` : undefined,
  });
}

function formatDiff(diff: AccessDiffResponse): string {
  const lines = [
    formatChanges("Added", diff.added),
    formatChanges("Removed", diff.removed),
    formatPrincipals(diff),
  ];
  if (diff.warnings.length > 0) {
    lines.push(`Warning: ${diff.warnings.join("; ")}`);
  }
  return lines.join("\n");
}

function formatChanges(label: string, values: string[]): string {
  if (values.length === 0) {
    return `${label}: none`;
  }
  const visible = values.slice(0, 8);
  const suffix = values.length > visible.length ? `; and ${values.length - visible.length} more` : "";
  return `${label} (${values.length}): ${visible.join("; ")}${suffix}`;
}

function formatPrincipals(diff: AccessDiffResponse): string {
  const principals = diff.affected_principals;
  if (principals.length === 0) {
    return "Affected users: none currently assigned";
  }
  const visible = principals.slice(0, 5).map((principal) => `${principal.source}/${principal.id}`);
  const suffix = principals.length > visible.length ? `; and ${principals.length - visible.length} more` : "";
  return `Affected users (${principals.length}): ${visible.join("; ")}${suffix}`;
}
