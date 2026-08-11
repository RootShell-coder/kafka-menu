import { elements } from "./dom";
import { state } from "./state";
import { applyCurrentTableView, currentTableColumns, currentTableViewSnapshot, type TableViewSnapshot } from "./table-view";

interface SavedTableView extends TableViewSnapshot { name: string; filter: string; }

let refreshScreen: () => Promise<void> = async () => undefined;

export function bindSavedTableViews(refresh: () => Promise<void>): void {
  refreshScreen = refresh;
  elements.tableViewButton.addEventListener("click", openSavedTableViews);
  elements.savedTableViewClose.addEventListener("click", () => elements.savedTableViewDialog.close());
  elements.savedTableViewSelect.addEventListener("change", loadSelectedView);
  elements.savedTableViewApply.addEventListener("click", () => void applyView(readFormView()));
  elements.savedTableViewDelete.addEventListener("click", deleteSelectedView);
  elements.savedTableViewForm.addEventListener("submit", (event) => {
    event.preventDefault();
    saveView();
  });
}

function openSavedTableViews(): void {
  elements.savedTableViewError.textContent = "";
  renderSavedOptions();
  writeFormView({ name: "", filter: state.filter, ...currentTableViewSnapshot() });
  elements.savedTableViewDialog.showModal();
}

function renderSavedOptions(selected = ""): void {
  const placeholder = option("", "Current unsaved view");
  elements.savedTableViewSelect.replaceChildren(placeholder, ...readViews().map((view) => option(view.name, view.name)));
  elements.savedTableViewSelect.value = selected;
  elements.savedTableViewDelete.disabled = !selected;
}

function loadSelectedView(): void {
  const selected = readViews().find((view) => view.name === elements.savedTableViewSelect.value);
  elements.savedTableViewDelete.disabled = !selected;
  if (selected) writeFormView(selected);
  else writeFormView({ name: "", filter: state.filter, ...currentTableViewSnapshot() });
}

function saveView(): void {
  try {
    const view = readFormView();
    if (!view.name) throw new Error("View name is required");
    const views = readViews().filter((item) => item.name !== view.name);
    views.push(view);
    views.sort((left, right) => left.name.localeCompare(right.name));
    if (views.length > 20) throw new Error("At most 20 views can be saved for one screen");
    localStorage.setItem(storageKey(), JSON.stringify(views));
    renderSavedOptions(view.name);
    elements.savedTableViewError.textContent = `Saved ${view.name}`;
  } catch (error) { elements.savedTableViewError.textContent = errorMessage(error); }
}

function deleteSelectedView(): void {
  const name = elements.savedTableViewSelect.value;
  if (!name) return;
  try {
    localStorage.setItem(storageKey(), JSON.stringify(readViews().filter((view) => view.name !== name)));
    renderSavedOptions();
    writeFormView({ name: "", filter: state.filter, ...currentTableViewSnapshot() });
  } catch (error) { elements.savedTableViewError.textContent = errorMessage(error); }
}

async function applyView(view: SavedTableView): Promise<void> {
  state.filter = view.filter.trim().toLowerCase();
  elements.topicFilter.value = view.filter;
  applyCurrentTableView(view);
  elements.savedTableViewDialog.close();
  await refreshScreen();
}

function writeFormView(view: SavedTableView): void {
  elements.savedTableViewName.value = view.name;
  elements.savedTableViewFilter.value = view.filter;
  elements.savedTableViewPageSize.value = String(view.pageSize);
  elements.savedTableViewSort.value = sortLabel(view);
  elements.savedTableViewSort.dataset.column = view.sortColumn === null ? "" : String(view.sortColumn);
  elements.savedTableViewSort.dataset.direction = view.sortDirection;
  const hidden = new Set(view.hiddenColumns);
  elements.savedTableViewColumns.replaceChildren(...currentTableColumns().map((label, index) => columnChoice(label, index, !hidden.has(index))));
}

function readFormView(): SavedTableView {
  const sortColumnValue = elements.savedTableViewSort.dataset.column ?? "";
  const hiddenColumns = [...elements.savedTableViewColumns.querySelectorAll<HTMLInputElement>("input:not(:checked)")].map((input) => Number(input.value));
  return {
    name: elements.savedTableViewName.value.trim(),
    filter: elements.savedTableViewFilter.value.trim(),
    pageSize: Number(elements.savedTableViewPageSize.value),
    sortColumn: sortColumnValue === "" ? null : Number(sortColumnValue),
    sortDirection: elements.savedTableViewSort.dataset.direction === "descending" ? "descending" : "ascending",
    hiddenColumns,
  };
}

function readViews(): SavedTableView[] {
  try {
    const value = JSON.parse(localStorage.getItem(storageKey()) ?? "[]");
    return Array.isArray(value) ? value.filter(validView).slice(0, 20) : [];
  } catch { return []; }
}

function validView(value: unknown): value is SavedTableView {
  if (!value || typeof value !== "object") return false;
  const view = value as Partial<SavedTableView>;
  return typeof view.name === "string" && typeof view.filter === "string" && typeof view.pageSize === "number" && Array.isArray(view.hiddenColumns);
}

function storageKey(): string {
  const principal = state.effectiveAccess?.principal;
  const user = principal ? `${principal.source}:${principal.id}` : "anonymous";
  const cluster = state.data?.active_cluster.id ?? "none";
  return `kafkamenu.table-views.v1:${encodeURIComponent(user)}:${encodeURIComponent(cluster)}:${state.activeScreen}`;
}

function columnChoice(label: string, index: number, checked: boolean): HTMLLabelElement {
  const row = document.createElement("label");
  const input = document.createElement("input");
  input.type = "checkbox"; input.value = String(index); input.checked = checked;
  row.append(input, label);
  return row;
}

function sortLabel(view: TableViewSnapshot): string {
  const column = view.sortColumn === null ? "Default" : currentTableColumns()[view.sortColumn] ?? `Column ${view.sortColumn + 1}`;
  return `${column}, ${view.sortDirection}`;
}
function option(value: string, label: string): HTMLOptionElement { const item = document.createElement("option"); item.value = value; item.textContent = label; return item; }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
