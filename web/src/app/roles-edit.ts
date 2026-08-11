import { archiveAccessRole, cloneAccessRole, deleteAccessRole, loadAccessRoleUsage, saveAccessRole } from "../api/client";
import type { AccessRoleRequest, AccessRoleRow, PermissionRow } from "../api/types";
import { confirmDangerAction } from "./confirm";
import { confirmRoleDiff } from "./access-diff";
import { elements } from "./dom";
import { setStatus } from "./render";
import { renderPermissionCatalog } from "./role-permission-catalog";
import { state } from "./state";

export function showCreateRoleDialog(): void { showRoleDialog(null); }
export function showEditSelectedRoleDialog(): void { const role=selectedRole(); if (role && !role.readonly && !role.archived_at) showRoleDialog(role); }
export function showCloneSelectedRoleDialog(): void { const role=selectedRole(); if (role) showRoleDialog(role, true); }
export function closeRoleEditorDialog(): void { elements.roleEditorDialog.close(); }

let cloneSourceID = "";

export async function submitRoleEditor(): Promise<boolean> {
	const request=roleRequest(); if (!request) return false;
	const editing=elements.roleEditorID.readOnly ? elements.roleEditorID.value : "";
	try {
		if (!await confirmRoleDiff(request)) return false;
		if (cloneSourceID) await cloneAccessRole(cloneSourceID, {id:request.id,name:request.name,description:request.description});
		else await saveAccessRole(request, editing);
		cloneSourceID=""; closeRoleEditorDialog(); setStatus(`Saved role ${request.name}`); return true;
	}
	catch(error) { elements.roleEditorError.textContent=errorMessage(error); return false; }
}

export async function deleteSelectedRole(): Promise<boolean> {
	const role=selectedRole(); if (!role || role.readonly || role.archived_at) return false;
	try {
		const usage=await loadAccessRoleUsage(role.id);
		if (usage.total>0) { setStatus(`Role ${role.name} is used by ${usage.total} role set(s); archive it instead`); return false; }
	} catch(error) { setStatus(errorMessage(error)); return false; }
	if (!await confirmDangerAction({title:"Delete unused role", message:`Permanently delete unused role ${role.name || role.id}?`, confirmLabel:"Delete"})) return false;
	try { await deleteAccessRole(role.id); setStatus(`Deleted role ${role.name}`); return true; } catch(error) { setStatus(errorMessage(error)); return false; }
}

export async function archiveSelectedRole(): Promise<boolean> {
	const role=selectedRole(); if (!role || role.readonly || role.archived_at) return false;
	try {
		const usage=await loadAccessRoleUsage(role.id);
		const scope=usage.total ? ` It remains effective in: ${usage.role_set_ids.join(", ")}.` : " It has no active Role Set bindings.";
		if (!await confirmDangerAction({title:"Archive role",message:`Archive ${role.name || role.id}?${scope} It will be hidden from new assignments.`,confirmLabel:"Archive"})) return false;
		await archiveAccessRole(role.id); setStatus(`Archived role ${role.name}`); return true;
	} catch(error) { setStatus(errorMessage(error)); return false; }
}

function showRoleDialog(role: AccessRoleRow | null, clone = false): void {
	cloneSourceID=clone ? role?.id ?? "" : "";
	elements.roleEditorTitle.textContent=clone ? "Clone role" : role ? "Edit custom role" : "Create custom role";
	elements.roleEditorID.value=clone ? "" : role?.id ?? ""; elements.roleEditorID.readOnly=Boolean(role) && !clone;
	elements.roleEditorName.value=clone ? `${role?.name ?? "Role"} copy` : role?.name ?? ""; elements.roleEditorDescription.value=role?.description ?? ""; elements.roleEditorError.textContent="";
	renderPermissions(role?.permissions ?? []);
	if (clone) elements.roleEditorPermissions.querySelectorAll("input").forEach((input) => { input.disabled=true; });
	elements.roleEditorDialog.showModal(); (role && !clone ? elements.roleEditorName : elements.roleEditorID).focus();
}

function renderPermissions(selected: PermissionRow[]): void {
	renderPermissionCatalog(elements.roleEditorPermissions, state.accessCapabilities, selected);
	const search = document.createElement("input");
	search.type = "search";
	search.placeholder = "Find resource, action or permission";
	search.className = "role-permission-search";
	search.autocomplete = "off";
	search.addEventListener("input", () => filterPermissionCatalog(search.value));
	elements.roleEditorPermissions.prepend(search);
}

function filterPermissionCatalog(value: string): void {
	const query = value.trim().toLowerCase();
	for (const resource of elements.roleEditorPermissions.querySelectorAll<HTMLElement>(".role-permission-resource")) {
		let visible = 0;
		for (const option of resource.querySelectorAll<HTMLElement>(".role-permission-option")) {
			option.hidden = Boolean(query) && !option.textContent?.toLowerCase().includes(query);
			if (!option.hidden) visible++;
		}
		resource.hidden = visible === 0;
	}
	for (const category of elements.roleEditorPermissions.querySelectorAll<HTMLElement>(".role-permission-category")) {
		category.hidden = !category.querySelector(".role-permission-resource:not([hidden])");
	}
}

function roleRequest(): AccessRoleRequest | null {
	const id=elements.roleEditorID.value.trim(), name=elements.roleEditorName.value.trim(); if (!id || !name) { elements.roleEditorError.textContent="Role ID and name are required"; return null; }
	const permissions=Array.from(elements.roleEditorPermissions.querySelectorAll("input:checked"), (node) => { const [resource,action]=(node as HTMLInputElement).value.split("\u0000"); return {resource,action}; });
	const version = elements.roleEditorID.readOnly ? selectedRole()?.version : undefined;
	return {id,version,name,description:elements.roleEditorDescription.value.trim(),permissions};
}
function selectedRole(): AccessRoleRow | null { return state.accessRoles.find((role)=>role.id===state.selectedAccessRoleID) ?? null; }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
