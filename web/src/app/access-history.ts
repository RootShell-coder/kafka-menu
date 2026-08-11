import {
  loadAccessGroupVersions,
  loadAccessRoleVersions,
  restoreAccessGroupVersion,
  restoreAccessRoleVersion,
  type AccessGroupVersionRow,
  type AccessRoleVersionRow,
} from "../api/access-history";
import type { AccessGroupRow, AccessRoleRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { requestMutationRefresh } from "./session-refresh-watcher";

export async function openRoleHistory(role: AccessRoleRow, canRestore: boolean): Promise<void> {
  const response = await loadAccessRoleVersions(role.id);
  showHistoryDialog({
    title: `Role history: ${role.name || role.id}`,
    currentVersion: role.version,
    rows: response.versions.map(roleVersionView),
    canRestore,
    restore: (version) => restoreRole(role.id, version),
  });
}

export async function openRoleSetHistory(roleSet: AccessGroupRow, canRestore: boolean): Promise<void> {
  const response = await loadAccessGroupVersions(roleSet.id);
  showHistoryDialog({
    title: `Role Set history: ${roleSet.name || roleSet.id}`,
    currentVersion: roleSet.version,
    rows: response.versions.map(roleSetVersionView),
    canRestore,
    restore: (version) => restoreRoleSet(roleSet.id, version),
  });
}

interface HistoryView {
  version: number;
  recordedAt: string;
  name: string;
  summary: string;
}

interface HistoryDialogOptions {
  title: string;
  currentVersion: number;
  rows: HistoryView[];
  canRestore: boolean;
  restore: (version: number) => Promise<boolean>;
}

function showHistoryDialog(options: HistoryDialogOptions): void {
  const dialog = document.createElement("dialog");
  dialog.className = "group-editor-dialog access-history-dialog";
  const content = document.createElement("div");
  content.className = "access-history-content";
  const title = document.createElement("h2");
  title.textContent = options.title;
  const list = document.createElement("ol");
  list.className = "access-history-list";
  if (options.rows.length === 0) {
    const empty = document.createElement("li");
    empty.textContent = "No saved versions";
    list.append(empty);
  }
  for (const row of options.rows) {
    list.append(historyItem(dialog, row, options));
  }
  const close = document.createElement("button");
  close.type = "button";
  close.className = "action-button";
  close.textContent = "Close";
  close.addEventListener("click", () => dialog.close());
  const footer = document.createElement("div");
  footer.className = "dialog-actions";
  footer.append(close);
  content.append(title, list, footer);
  dialog.append(content);
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  document.body.append(dialog);
  dialog.showModal();
}

function historyItem(dialog: HTMLDialogElement, row: HistoryView, options: HistoryDialogOptions): HTMLLIElement {
  const item = document.createElement("li");
  const heading = document.createElement("strong");
  const current = row.version === options.currentVersion;
  heading.textContent = `Version ${row.version}${current ? " (current)" : ""} — ${row.name}`;
  const timestamp = document.createElement("time");
  timestamp.dateTime = row.recordedAt;
  timestamp.textContent = new Date(row.recordedAt).toLocaleString();
  const summary = document.createElement("p");
  summary.textContent = row.summary;
  item.append(heading, timestamp, summary);
  if (!current && options.canRestore) {
    const restore = document.createElement("button");
    restore.type = "button";
    restore.className = "action-button danger";
    restore.textContent = "Restore as new version";
    restore.addEventListener("click", async () => {
      restore.disabled = true;
      try {
        if (await options.restore(row.version)) dialog.close();
      } finally {
        restore.disabled = false;
      }
    });
    item.append(restore);
  }
  return item;
}

function roleVersionView(row: AccessRoleVersionRow): HistoryView {
  const permissions = row.permissions.map((permission) => `${permission.resource}:${permission.action}`);
  return {
    version: row.version,
    recordedAt: row.recorded_at,
    name: row.name,
    summary: `${row.description || "No description"}. Permissions: ${permissions.join(", ") || "none"}`,
  };
}

function roleSetVersionView(row: AccessGroupVersionRow): HistoryView {
  const bindings = row.role_bindings.map((binding) => {
    const clusters = binding.cluster_patterns?.join(", ") || "all clusters";
    const resources = binding.resource_patterns?.join(", ") || "all resources";
    return `${binding.role_id} (${clusters}; ${resources})`;
  });
  return {
    version: row.version,
    recordedAt: row.recorded_at,
    name: row.name,
    summary: `${row.description || "No description"}. Bindings: ${bindings.join(" | ") || "none"}`,
  };
}

async function restoreRole(id: string, version: number): Promise<boolean> {
  const requiredText = `RESTORE ROLE ${id} VERSION ${version}`;
  if (!await confirmDangerAction({
    title: "Restore role version",
    message: `Version ${version} will be saved as a new current version. Existing history and audit events remain unchanged.`,
    confirmLabel: "Restore version",
    requiredText,
  })) return false;
  await restoreAccessRoleVersion(id, version, requiredText);
  requestMutationRefresh();
  return true;
}

async function restoreRoleSet(id: string, version: number): Promise<boolean> {
  const requiredText = `RESTORE ROLE SET ${id} VERSION ${version}`;
  if (!await confirmDangerAction({
    title: "Restore Role Set version",
    message: `Version ${version} will be saved as a new current version. Existing history and audit events remain unchanged.`,
    confirmLabel: "Restore version",
    requiredText,
  })) return false;
  await restoreAccessGroupVersion(id, version, requiredText);
  requestMutationRefresh();
  return true;
}
