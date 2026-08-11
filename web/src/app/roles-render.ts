import type { AccessRoleRow, PermissionRow } from "../api/types";
import { elements } from "./dom";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderRoles(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void, rerender = () => renderRoles(renderTableHeader, appendDetail)): void {
	const rows = state.accessRoles.filter(matchesFilter);
	elements.topicCount.textContent = formatRowCount(rows.length);
	elements.topicsBody.replaceChildren();
	renderTableHeader(["Role", "Kind", "Permissions", "Editing"]);
	if (state.groupsState === "loading") return appendEmpty("Loading roles");
	if (state.groupsState === "error") return appendEmpty(state.groupsError);
	if (rows.length === 0) return appendEmpty("No roles");
	if (!rows.some((role) => role.id === state.selectedAccessRoleID)) state.selectedAccessRoleID = rows[0].id;
	for (const role of rows) {
		const row = document.createElement("tr");
		if (role.id === state.selectedAccessRoleID) row.className = "selected";
		const stateLabel=role.archived_at ? statusBadge("Archived", "warning") : role.readonly ? statusBadge("Read only", "warning") : statusBadge("Editable", "success");
		row.innerHTML = `<td title="${escapeAttribute(role.name || role.id)}">${escapeHTML(role.name || role.id)}</td><td>${escapeHTML(role.kind)} v${role.version || 1}</td><td>${role.permissions.length}</td><td>${stateLabel}</td>`;
		bindSelectableRow(row, role.id === state.selectedAccessRoleID, () => { state.selectedAccessRoleID = role.id; rerender(); });
		elements.topicsBody.append(row);
	}
	renderDetails(rows.find((role) => role.id === state.selectedAccessRoleID) ?? null, appendDetail);
}

function renderDetails(role: AccessRoleRow | null, appendDetail: (label: string, value: string) => void): void {
	elements.detailsList.replaceChildren(); elements.detailsActions.replaceChildren();
	if (!role) return appendDetail("State", "No selected role");
	appendDetail("Role ID", role.id); appendDetail("Name", role.name); appendDetail("Description", role.description || "-"); appendDetail("Kind", role.kind); appendDetail("Definition version", String(role.version || 1)); appendDetail("Lifecycle", role.archived_at ? `Archived ${new Date(role.archived_at).toLocaleString()}` : role.readonly ? "Builtin / immutable" : "Active custom role");
	appendDetail("Permissions", permissionSummary(role.permissions));
}
function permissionSummary(permissions: PermissionRow[]): string {
	if (!permissions.length) return "No permissions";
	return permissions.map((item) => {
		const descriptor = state.accessCapabilities.find((capability) => capability.resource === item.resource && capability.action === item.action);
		return descriptor ? `${descriptor.resource_label}: ${descriptor.action_label}` : `${item.resource}: ${item.action}`;
	}).join(", ");
}
function matchesFilter(role: AccessRoleRow): boolean { if (!state.filter) return true; return [role.id, role.name, role.description, permissionSummary(role.permissions)].some((value) => value.toLowerCase().includes(state.filter)); }
function appendEmpty(message: string): void { const row=document.createElement("tr"); row.innerHTML=`<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`; elements.topicsBody.append(row); elements.detailsList.replaceChildren(); elements.detailsActions.replaceChildren(); }
