import type { AccessGroupRequest, AccessGroupRow, RoleBindingRow } from "../api/types";
import { deleteAccessGroup, saveAccessGroup } from "../api/client";
import { confirmDangerAction } from "./confirm";
import { confirmRoleSetDiff } from "./access-diff";
import { elements } from "./dom";
import { setStatus } from "./render";
import { state } from "./state";

const editIDKey = "editId";

export function showCreateGroupDialog(): void {
  openGroupEditor(null);
}

export function showEditSelectedGroupDialog(): void {
  const group = selectedCustomGroup();
  if (!group) {
    return;
  }
  openGroupEditor(group);
}

export async function submitGroupEditor(): Promise<boolean> {
  const request = groupRequestFromForm();
  if (!request) {
    return false;
  }
  const editID = elements.groupEditorForm.dataset[editIDKey] || "";
  try {
    if (!await confirmRoleSetDiff(request)) {
      return false;
    }
    await saveAccessGroup(request, editID || undefined);
    closeGroupEditorDialog();
    state.selectedAccessGroupID = request.id;
    return true;
  } catch (error) {
    elements.groupEditorError.textContent = errorMessage(error);
    return false;
  }
}

export async function deleteSelectedGroup(): Promise<boolean> {
  const group = selectedCustomGroup();
  if (!group) {
    return false;
  }
  const confirmed = await confirmDangerAction({
    title: "Delete custom group",
    message: `Delete custom group "${group.name || group.id}"? Assigned users will lose this application group mapping.`,
    confirmLabel: "Delete",
  });
  if (!confirmed) {
    return false;
  }
  try {
    await deleteAccessGroup(group.id);
    state.selectedAccessGroupID = null;
    return true;
  } catch (error) {
    setStatus(errorMessage(error));
    return false;
  }
}

export function closeGroupEditorDialog(): void {
  elements.groupEditorForm.dataset[editIDKey] = "";
  elements.groupEditorID.value = "";
  elements.groupEditorName.value = "";
  elements.groupEditorDescription.value = "";
  elements.groupEditorError.textContent = "";
  if (elements.groupEditorDialog.open) {
    elements.groupEditorDialog.close();
  }
}

function openGroupEditor(group: AccessGroupRow | null): void {
  elements.groupEditorForm.dataset[editIDKey] = group?.id ?? "";
  elements.groupEditorTitle.textContent = group ? "Edit custom group" : "Create custom group";
  elements.groupEditorID.value = group?.id ?? "";
  elements.groupEditorID.readOnly = Boolean(group);
  elements.groupEditorName.value = group?.name ?? "";
  elements.groupEditorDescription.value = group?.description ?? "";
  elements.groupEditorError.textContent = "";
  renderRoleBindings(group);
  elements.groupEditorDialog.showModal();
  if (group) {
    elements.groupEditorName.focus();
  } else {
    elements.groupEditorID.focus();
  }
}

function renderRoleBindings(group: AccessGroupRow | null): void {
  elements.groupEditorRoles.replaceChildren();
  const bindings = new Map((group?.role_bindings ?? []).map((binding) => [binding.role_id, binding]));
	for (const role of state.accessRoles) {
		const binding = bindings.get(role.id);
		if (role.archived_at && !binding) continue;
    const option = document.createElement("div"); option.className = "capability-option"; option.dataset.role = role.id;
    const checkbox = document.createElement("input"); checkbox.type = "checkbox"; checkbox.value = role.id; checkbox.checked = Boolean(binding);
    const body = document.createElement("span");
    const name = document.createElement("span"); name.className = "capability-name"; name.textContent = role.name || role.id;
		const description = document.createElement("span"); description.className = "capability-description"; description.textContent = role.archived_at ? `Archived; remove this existing binding when ready. ${role.description}` : role.description || `${role.permissions.length} permissions`;
    const clusters = roleScopeInput("cluster_patterns", "Cluster regex patterns", binding?.cluster_patterns);
    const resources = roleScopeInput("resource_patterns", "Resource regex patterns", binding?.resource_patterns);
    const feedback = document.createElement("small");
    feedback.className = "scope-pattern-feedback";
    body.append(name, document.createElement("br"), description, clusters, resources, feedback);
    const updateFeedback = () => renderScopeFeedback(option, feedback);
    clusters.addEventListener("input", updateFeedback);
    resources.addEventListener("input", updateFeedback);
    checkbox.addEventListener("change", () => {
      for (const input of option.querySelectorAll("input[data-scope]")) {
        (input as HTMLInputElement).disabled = !checkbox.checked;
      }
      updateFeedback();
    });
    option.append(checkbox, body); elements.groupEditorRoles.append(option);
    for (const input of option.querySelectorAll("input[data-scope]")) (input as HTMLInputElement).disabled = !checkbox.checked;
    updateFeedback();
  }
}

function roleScopeInput(scope: string, placeholder: string, values: string[] | undefined): HTMLInputElement {
  const input=document.createElement("input"); input.type="text"; input.dataset.scope=scope; input.placeholder=placeholder; input.value=(values ?? []).join(", "); return input;
}

function groupRequestFromForm(): AccessGroupRequest | null {
  const id = elements.groupEditorID.value.trim();
  const name = elements.groupEditorName.value.trim();
  if (!id) {
    elements.groupEditorError.textContent = "Group ID is required";
    return null;
  }
  if (!name) {
    elements.groupEditorError.textContent = "Name is required";
    return null;
  }
  const invalidScope = validateSelectedScopes();
  if (invalidScope) {
    elements.groupEditorError.textContent = invalidScope;
    return null;
  }
  return {
    id,
    version: elements.groupEditorForm.dataset[editIDKey] ? selectedCustomGroup()?.version : undefined,
    name,
    description: elements.groupEditorDescription.value.trim(),
    role_bindings: selectedRoleBindings(),
  };
}

function validateSelectedScopes(): string {
  for (const option of elements.groupEditorRoles.querySelectorAll<HTMLElement>(".capability-option")) {
    const checkbox = option.querySelector<HTMLInputElement>('input[type="checkbox"]');
    if (!checkbox?.checked) continue;
    for (const input of option.querySelectorAll<HTMLInputElement>("input[data-scope]")) {
      for (const pattern of scopeValues(input)) {
        try { new RegExp(pattern); }
        catch { return `Invalid regular expression for ${checkbox.value}: ${pattern}`; }
      }
    }
  }
  return "";
}

function renderScopeFeedback(option: HTMLElement, feedback: HTMLElement): void {
  const checkbox = option.querySelector<HTMLInputElement>('input[type="checkbox"]');
  if (!checkbox?.checked) { feedback.textContent = "Role is not assigned"; return; }
  const clusterPatterns = scopeInputValues(option, "cluster_patterns");
  const resourcePatterns = scopeInputValues(option, "resource_patterns");
  const invalid = [...clusterPatterns, ...resourcePatterns].find((pattern) => !validPattern(pattern));
  if (invalid) { feedback.textContent = `Invalid regex: ${invalid}`; feedback.classList.add("danger"); return; }
  feedback.classList.toggle("danger", [...clusterPatterns, ...resourcePatterns].some(isUnrestrictedPattern));
  const clusters = matchingExamples(clusterPatterns, state.clusters.map((cluster) => cluster.id));
  const resources = matchingExamples(resourcePatterns, resourceExamples());
  const warning = [...clusterPatterns, ...resourcePatterns].some(isUnrestrictedPattern) ? "Warning: unrestricted pattern. " : "";
  feedback.textContent = `${warning}Matches clusters: ${clusters}; resources: ${resources}`;
}

function scopeInputValues(option: HTMLElement, scope: string): string[] {
  const input = option.querySelector<HTMLInputElement>(`input[data-scope="${scope}"]`);
  return input ? scopeValues(input) : [];
}

function scopeValues(input: HTMLInputElement): string[] {
  return input.value.split(/[,\n]/).map((value) => value.trim()).filter(Boolean);
}

function validPattern(pattern: string): boolean {
  try { new RegExp(pattern); return true; } catch { return false; }
}

function isUnrestrictedPattern(pattern: string): boolean {
  return pattern === ".*" || pattern === "^.*$";
}

function matchingExamples(patterns: string[], values: string[]): string {
  if (patterns.length === 0) return "all";
  const expressions = patterns.map((pattern) => new RegExp(pattern));
  const matches = values.filter((value) => expressions.some((expression) => expression.test(value))).slice(0, 3);
  return matches.length ? matches.join(", ") : "none loaded";
}

function resourceExamples(): string[] {
  return [
    ...(state.data?.topics ?? []).map((topic) => topic.name),
    ...(state.data?.consumer_groups ?? []).map((group) => group.group_id),
    ...state.schemaSubjects.map((subject) => subject.name),
    ...state.ksqlObjects.map((object) => object.name),
    ...state.connectConnectors.map((connector) => connector.name),
  ];
}

function selectedRoleBindings(): RoleBindingRow[] {
  const bindings: RoleBindingRow[] = [];
  for (const option of elements.groupEditorRoles.querySelectorAll(".capability-option")) {
    if (!(option instanceof HTMLElement)) continue;
    const checkbox=option.querySelector("input[type=checkbox]"); if (!(checkbox instanceof HTMLInputElement) || !checkbox.checked) continue;
    bindings.push({ role_id: checkbox.value, cluster_patterns: roleScopeValues(option, "cluster_patterns"), resource_patterns: roleScopeValues(option, "resource_patterns") });
  }
	return bindings.length > 0 ? bindings : [{ role_id: "no-roles" }];
}

function roleScopeValues(option: HTMLElement, scope: string): string[] {
	const input=option.querySelector(`input[data-scope="${scope}"]`); if (!(input instanceof HTMLInputElement)) return [];
	return scopeValues(input);
}

function selectedCustomGroup(): AccessGroupRow | null {
  const group = state.accessGroups.find((item) => item.id === state.selectedAccessGroupID);
  if (!group || group.kind !== "custom" || group.readonly) {
    return null;
  }
  return group;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
