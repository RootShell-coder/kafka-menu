import { hasCapability } from "./access";
import { elements } from "./dom";
import { dispatchGroupCreate, dispatchGroupDelete, dispatchGroupEdit, dispatchRoleArchive, dispatchRoleClone, dispatchRoleCreate, dispatchRoleDelete, dispatchRoleEdit } from "./events";
import { renderGroups } from "./groups-render";
import { renderRoles } from "./roles-render";
import { state } from "./state";
import { clearServerTable } from "./table-view";
import { renderUsers } from "./users-render";
import { persistUserFilters, restoreUserFilters } from "./users-filters";
import { openRoleHistory, openRoleSetHistory } from "./access-history";

type HeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderUsersSection(renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  restoreUserFilters();
  const rerender = () => renderUsersSection(renderHeader, appendDetail);
  if (state.usersView === "profiles") renderGroups(renderHeader, appendDetail, rerender);
  else if (state.usersView === "roles") renderRoles(renderHeader, appendDetail, rerender);
  else renderUsers(renderHeader, appendDetail, rerender);
  renderUsersToolbar(rerender);
}

function renderUsersToolbar(rerender: () => void): void {
  elements.screenActions.replaceChildren();
  const toolbar = document.createElement("div");
  toolbar.id = "users-workspace-toolbar";
  toolbar.className = "users-management-toolbar users-workspace-toolbar";
  toolbar.append(viewButton("Users", "users", rerender));
  if (hasCapability("user_admin.read")) toolbar.append(accessWorkspaceButton(rerender));
  if (state.usersView === "users") appendDirectoryFilters(toolbar);
  else if (hasCapability("user_admin.read")) {
    const modes = document.createElement("div");
    modes.className = "access-management-modes";
    modes.append(viewButton("Role sets", "profiles", rerender), viewButton("Roles", "roles", rerender));
    toolbar.append(modes);
  }
  appendManagementActions(toolbar);
  elements.screenActions.append(toolbar);
}

function appendDirectoryFilters(toolbar: HTMLElement): void {
  const filters = document.createElement("div");
  filters.className = "user-access-filters";
  filters.setAttribute("aria-label", "Filter users by assigned access");
  for (const [label, value] of [["All", "all"], ["With roles", "assigned"], ["Without roles", "unassigned"]] as const) {
    const button = actionButton(label, () => {
      if (state.userAccessFilter === value) return;
      state.userAccessFilter = value;
      persistUserFilters();
      clearServerTable("users");
      elements.topicFilter.dispatchEvent(new Event("input"));
    });
    button.classList.add("filter-button");
    button.setAttribute("aria-pressed", String(state.userAccessFilter === value));
    if (state.userAccessFilter === value) button.classList.add("primary");
    filters.append(button);
  }
  filters.append(
    filterSelect("Role set", state.userRoleSetFilter, [["Any role set", ""], ...state.accessGroups.map((group) => [group.name || group.id, group.id] as [string, string])], (value) => { state.userRoleSetFilter = value; }),
    filterSelect("Cluster", state.userClusterFilter, [["Any cluster", ""], ...state.clusters.map((cluster) => [cluster.name || cluster.id, cluster.id] as [string, string])], (value) => { state.userClusterFilter = value; }),
  );
  toolbar.append(filters);
}

function filterSelect(label: string, selected: string, options: [string, string][], update: (value: string) => void): HTMLSelectElement {
  const select = document.createElement("select");
  select.className = "user-filter-select";
  select.setAttribute("aria-label", label);
  for (const [text, value] of options) {
    const option = document.createElement("option"); option.value = value; option.textContent = text; option.selected = value === selected; select.append(option);
  }
  select.addEventListener("change", () => { update(select.value); persistUserFilters(); clearServerTable("users"); elements.topicFilter.dispatchEvent(new Event("input")); });
  return select;
}

function viewButton(label: string, view: typeof state.usersView, rerender: () => void): HTMLButtonElement {
  const button = actionButton(label, () => {
    state.usersView = view;
    state.filter = "";
    elements.topicFilter.value = "";
    if (view !== "users") clearServerTable("users");
    rerender();
    if (view === "users") elements.topicFilter.dispatchEvent(new Event("input"));
  });
  if (state.usersView === view) button.classList.add("primary");
  return button;
}

function accessWorkspaceButton(rerender: () => void): HTMLButtonElement {
  const button = actionButton("Roles & groups", () => {
    if (state.usersView === "users") state.usersView = "profiles";
    state.filter = "";
    elements.topicFilter.value = "";
    clearServerTable("users");
    rerender();
  });
  if (state.usersView !== "users") button.classList.add("primary");
  return button;
}

function appendManagementActions(toolbar: HTMLElement): void {
  if (state.usersView === "profiles") {
    const selected = state.accessGroups.find((group) => group.id === state.selectedAccessGroupID);
    const editable = Boolean(selected && selected.kind === "custom" && !selected.readonly);
    toolbar.append(
      actionButton("Create role set", dispatchGroupCreate, !hasCapability("user_admin.create")),
      actionButton("Edit role set", dispatchGroupEdit, !hasCapability("user_admin.update") || !editable),
      actionButton("Version history", () => { if (selected) void openRoleSetHistory(selected, hasCapability("user_admin.update") && editable); }, !selected || !hasCapability("user_admin.read")),
      actionButton("Delete role set", dispatchGroupDelete, !hasCapability("user_admin.delete") || !editable, true),
    );
  }
  if (state.usersView === "roles") {
		const selected = state.accessRoles.find((role) => role.id === state.selectedAccessRoleID);
		const editable = Boolean(selected && selected.kind === "custom" && !selected.readonly && !selected.archived_at);
		toolbar.append(
			actionButton("Create role", dispatchRoleCreate, !hasCapability("user_admin.create")),
			actionButton("Clone role", dispatchRoleClone, !hasCapability("user_admin.create") || !selected),
			actionButton("Edit role", dispatchRoleEdit, !hasCapability("user_admin.update") || !editable),
			actionButton("Version history", () => { if (selected) void openRoleHistory(selected, hasCapability("user_admin.update") && editable); }, !selected || !hasCapability("user_admin.read")),
			actionButton("Archive role", dispatchRoleArchive, !hasCapability("user_admin.update") || !editable),
			actionButton("Delete role", dispatchRoleDelete, !hasCapability("user_admin.delete") || !editable, true),
    );
  }
}

function actionButton(label: string, handler: () => void, disabled = false, danger = false): HTMLButtonElement {
  const button = document.createElement("button");
  button.type = "button";
  button.className = `action-button${danger ? " danger" : ""}`;
  button.textContent = label;
  button.disabled = disabled;
  button.addEventListener("click", handler);
  return button;
}
