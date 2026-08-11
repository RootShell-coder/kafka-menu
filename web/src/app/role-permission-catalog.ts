import type { CapabilityRow } from "../api/access-types";
import type { PermissionRow } from "../api/types";

interface PermissionOption extends PermissionRow {
  category: string;
  resourceLabel: string;
  actionLabel: string;
  descriptions: string[];
  dangerous: boolean;
  requiresWritableCluster: boolean;
}

const categoryOrder = ["Kafka", "Governance", "Platform", "System", "Other"];

export function renderPermissionCatalog(host: HTMLElement, capabilities: CapabilityRow[], selected: PermissionRow[]): void {
  host.replaceChildren();
  const selectedKeys = new Set(selected.map(permissionKey));
  const grouped = groupPermissions(capabilities);
  for (const category of [...grouped.keys()].sort(compareCategories)) {
    const section = document.createElement("section");
    section.className = "role-permission-category";
    const heading = document.createElement("h3");
    heading.textContent = category;
    section.append(heading);
    const resources = grouped.get(category)!;
    for (const resource of [...resources.keys()].sort()) {
      const group = document.createElement("fieldset");
      group.className = "role-permission-resource";
      const legend = document.createElement("legend");
      legend.textContent = resource;
      group.append(legend);
      const actions = document.createElement("div");
      actions.className = "role-permission-actions";
      for (const permission of resources.get(resource)!.sort((a, b) => a.actionLabel.localeCompare(b.actionLabel))) {
        actions.append(permissionOption(permission, selectedKeys.has(permissionKey(permission))));
      }
      group.append(actions);
      section.append(group);
    }
    host.append(section);
  }
}

function groupPermissions(capabilities: CapabilityRow[]): Map<string, Map<string, PermissionOption[]>> {
  const unique = new Map<string, PermissionOption>();
  for (const capability of capabilities) {
    if (!capability.resource || !capability.action) continue;
    const key = permissionKey(capability);
    const current = unique.get(key) ?? {
      resource: capability.resource,
      action: capability.action,
      category: capability.category || "Other",
      resourceLabel: capability.resource_label || capability.resource,
      actionLabel: capability.action_label || capability.action,
      descriptions: [],
      dangerous: false,
      requiresWritableCluster: false,
    };
    if (capability.description && !current.descriptions.includes(capability.description)) current.descriptions.push(capability.description);
    current.dangerous ||= capability.dangerous;
    current.requiresWritableCluster ||= capability.requires_writable_cluster;
    unique.set(key, current);
  }
  const grouped = new Map<string, Map<string, PermissionOption[]>>();
  for (const permission of unique.values()) {
    const resources = grouped.get(permission.category) ?? new Map<string, PermissionOption[]>();
    resources.set(permission.resourceLabel, [...(resources.get(permission.resourceLabel) ?? []), permission]);
    grouped.set(permission.category, resources);
  }
  return grouped;
}

function permissionOption(permission: PermissionOption, selected: boolean): HTMLLabelElement {
  const label = document.createElement("label");
  label.className = `role-permission-option${permission.dangerous ? " dangerous" : ""}`;
  const checkbox = document.createElement("input");
  checkbox.type = "checkbox";
  checkbox.value = permissionKey(permission);
  checkbox.checked = selected;
  const body = document.createElement("span");
  const title = document.createElement("strong");
  title.textContent = permission.actionLabel;
  const detail = document.createElement("small");
  detail.textContent = permission.descriptions.join("; ") || `${permission.resource}:${permission.action}`;
  body.append(title, detail);
  if (permission.requiresWritableCluster) {
    const badge = document.createElement("small");
    badge.className = "role-permission-badge";
    badge.textContent = permission.dangerous ? "Write · dangerous" : "Write";
    body.append(badge);
  }
  label.append(checkbox, body);
  return label;
}

function compareCategories(a: string, b: string): number {
  const left = categoryOrder.indexOf(a), right = categoryOrder.indexOf(b);
  return (left < 0 ? categoryOrder.length : left) - (right < 0 ? categoryOrder.length : right) || a.localeCompare(b);
}

function permissionKey(permission: PermissionRow): string { return `${permission.resource}\u0000${permission.action}`; }
