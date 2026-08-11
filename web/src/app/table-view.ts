import { elements } from "./dom";
import { type ScreenKey, state } from "./state";

type SortDirection = "ascending" | "descending";

interface TableViewState {
  page: number;
  pageSize: number;
  sortColumn: number | null;
  sortDirection: SortDirection;
  hiddenColumns: Set<number>;
}

export interface TableViewSnapshot { pageSize: number; sortColumn: number | null; sortDirection: SortDirection; hiddenColumns: number[]; }

interface ServerTableState {
  total: number;
  nextPageToken: string;
  pageTokens: string[];
  sortFields: string[];
  reload: () => void;
}

const DEFAULT_PAGE_SIZE = 25;
const views = new Map<ScreenKey, TableViewState>();
const serverViews = new Map<ScreenKey, ServerTableState>();
const columns = new Map<ScreenKey, string[]>();
const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });
let updateScheduled = false;

export function bindTableViewControls(): void {
  elements.tablePageSize.addEventListener("change", () => {
    const view = currentView();
    const pageSize = Number.parseInt(elements.tablePageSize.value, 10);
    view.pageSize = Number.isFinite(pageSize) && pageSize > 0 ? pageSize : DEFAULT_PAGE_SIZE;
    view.page = 0;
    const server = serverViews.get(state.activeScreen);
    if (server) { server.pageTokens = []; server.reload(); } else applyTableView();
  });

  elements.tablePrevious.addEventListener("click", () => {
    const view = currentView();
		const server = serverViews.get(state.activeScreen);
		if (server) { if (server.pageTokens.length > 0) server.pageTokens.pop(); view.page = server.pageTokens.length; server.reload(); return; }
    view.page = Math.max(0, view.page - 1);
    applyTableView();
  });

  elements.tableNext.addEventListener("click", () => {
		const server = serverViews.get(state.activeScreen);
		if (server) { if (!server.nextPageToken) return; server.pageTokens.push(server.nextPageToken); currentView().page = server.pageTokens.length; server.reload(); return; }
    currentView().page += 1;
    applyTableView();
  });
}

export function resetCurrentTablePage(): void {
  currentView().page = 0;
	const server = serverViews.get(state.activeScreen);
	if (server) server.pageTokens = [];
}

export function configureServerTable(total: number, nextPageToken: string, sortFields: string[], reload: () => void, defaultDirection?: SortDirection, screen: ScreenKey = state.activeScreen): void {
	const current = serverViews.get(screen);
	if (!current && defaultDirection) {
		const view = viewFor(screen);
		view.sortColumn = 0;
		view.sortDirection = defaultDirection;
	}
	serverViews.set(screen, { total, nextPageToken, sortFields, reload, pageTokens: current?.pageTokens ?? [] });
}

export function clearServerTable(screen: ScreenKey = state.activeScreen): void {
	serverViews.delete(screen);
}

export function serverTableRequest(screen: ScreenKey = state.activeScreen): { pageSize: number; pageToken: string; sort: string; order: "asc" | "desc" } {
	const view = viewFor(screen);
	const server = serverViews.get(screen);
	const sort = view.sortColumn === null ? (server?.sortFields[0] ?? "") : (server?.sortFields[view.sortColumn] ?? server?.sortFields[0] ?? "");
	return { pageSize: view.pageSize, pageToken: server?.pageTokens.at(-1) ?? "", sort, order: view.sortDirection === "descending" ? "desc" : "asc" };
}

function viewFor(screen: ScreenKey): TableViewState {
  let view = views.get(screen);
  if (!view) {
    view = { page: 0, pageSize: DEFAULT_PAGE_SIZE, sortColumn: null, sortDirection: "ascending", hiddenColumns: new Set() };
    views.set(screen, view);
  }
  return view;
}

export function serverTableIsFirstPage(): boolean {
	return (serverViews.get(state.activeScreen)?.pageTokens.length ?? 0) === 0;
}

export function renderSortableTableHeader(labels: string[], sortableColumns?: ReadonlySet<number>): void {
  const header = elements.topicsBody.closest("table")?.querySelector("thead tr");
  if (!header) {
    return;
  }

  const view = currentView();
  columns.set(state.activeScreen, [...labels]);
  header.replaceChildren();
  labels.forEach((label, column) => {
    const th = document.createElement("th");
		const server = serverViews.get(state.activeScreen);
		if ((sortableColumns && !sortableColumns.has(column)) || (server && !server.sortFields[column])) {
			th.textContent = label;
			header.append(th);
			return;
		}
    const button = document.createElement("button");
    button.type = "button";
    button.className = "table-sort-button";
    button.dataset.column = String(column);
    button.textContent = label;
    button.title = `Sort by ${label}`;
    button.setAttribute("aria-label", `Sort by ${label}`);
    button.addEventListener("click", () => {
      if (view.sortColumn === column) {
        view.sortDirection = view.sortDirection === "ascending" ? "descending" : "ascending";
      } else {
        view.sortColumn = column;
        view.sortDirection = "ascending";
      }
      view.page = 0;
			const server = serverViews.get(state.activeScreen);
			if (server) { server.pageTokens = []; server.reload(); } else applyTableView();
    });
    th.append(button);
    header.append(th);
  });

  scheduleTableViewUpdate();
}

function scheduleTableViewUpdate(): void {
  if (updateScheduled) {
    return;
  }
  updateScheduled = true;
  queueMicrotask(() => {
    updateScheduled = false;
    applyTableView();
  });
}

function applyTableView(): void {
  const view = currentView();
  let rows = Array.from(elements.topicsBody.rows).filter((row) => !row.querySelector(".empty-cell") && !row.classList.contains("schema-workspace-row"));
	const server = serverViews.get(state.activeScreen);
	applyColumnVisibility(view);
	if (server) {
		const start = server.total === 0 ? 0 : server.pageTokens.length * view.pageSize + 1;
		const end = server.total === 0 ? 0 : start + rows.length - 1;
		const pageCount = Math.max(1, Math.ceil(server.total / view.pageSize));
		elements.topicCount.textContent = server.total === 0 ? "0 rows" : `${start}-${end} of ${server.total}`;
		elements.tablePageStatus.textContent = `Page ${server.pageTokens.length + 1} of ${pageCount}`;
		elements.tablePageSize.value = String(view.pageSize);
		elements.tablePrevious.disabled = server.pageTokens.length === 0;
		elements.tableNext.disabled = !server.nextPageToken;
		updateSortIndicators(view);
		return;
	}
  const total = rows.length;

  if (view.sortColumn !== null) {
    rows = rows
      .map((row, index) => ({ row, index }))
      .sort((left, right) => {
        const result = compareCells(left.row.cells[view.sortColumn!], right.row.cells[view.sortColumn!]);
        if (result === 0) {
          return left.index - right.index;
        }
        return view.sortDirection === "ascending" ? result : -result;
      })
      .map(({ row }) => row);
    rows.forEach((row) => elements.topicsBody.append(row));
  }

  const pageCount = Math.max(1, Math.ceil(total / view.pageSize));
  view.page = Math.min(view.page, pageCount - 1);
  const start = view.page * view.pageSize;
  const end = Math.min(total, start + view.pageSize);

  rows.forEach((row, index) => {
    row.hidden = index < start || index >= end;
  });

  elements.topicCount.textContent = total === 0 ? "0 rows" : `${start + 1}-${end} of ${total}`;
  elements.tablePageStatus.textContent = `Page ${view.page + 1} of ${pageCount}`;
  elements.tablePageSize.value = String(view.pageSize);
  elements.tablePrevious.disabled = total === 0 || view.page === 0;
  elements.tableNext.disabled = total === 0 || view.page >= pageCount - 1;
  updateSortIndicators(view);
}

export function currentTableViewSnapshot(): TableViewSnapshot {
  const view = currentView();
  return { pageSize: view.pageSize, sortColumn: view.sortColumn, sortDirection: view.sortDirection, hiddenColumns: [...view.hiddenColumns].sort((a, b) => a - b) };
}

export function currentTableColumns(): string[] { return [...(columns.get(state.activeScreen) ?? [])]; }

export function applyCurrentTableView(snapshot: TableViewSnapshot): void {
  const view = currentView();
  view.page = 0;
  view.pageSize = [25, 50, 100].includes(snapshot.pageSize) ? snapshot.pageSize : DEFAULT_PAGE_SIZE;
  view.sortColumn = snapshot.sortColumn;
  view.sortDirection = snapshot.sortDirection === "descending" ? "descending" : "ascending";
  view.hiddenColumns = new Set(snapshot.hiddenColumns.filter((column) => Number.isSafeInteger(column) && column >= 0));
  const server = serverViews.get(state.activeScreen);
  if (server) server.pageTokens = [];
  applyTableView();
}

function applyColumnVisibility(view: TableViewState): void {
  const table = elements.topicsBody.closest("table");
  const header = table?.querySelectorAll<HTMLTableCellElement>("thead th") ?? [];
  header.forEach((cell, index) => { cell.hidden = view.hiddenColumns.has(index); });
  for (const row of elements.topicsBody.rows) {
    if (row.querySelector(".empty-cell")) continue;
    [...row.cells].forEach((cell, index) => { cell.hidden = view.hiddenColumns.has(index); });
  }
}

function compareCells(left: HTMLTableCellElement | undefined, right: HTMLTableCellElement | undefined): number {
  const leftValue = cellValue(left);
  const rightValue = cellValue(right);
  const leftNumber = parseNumber(leftValue);
  const rightNumber = parseNumber(rightValue);
  if (leftNumber !== null && rightNumber !== null) {
    return leftNumber - rightNumber;
  }
  return collator.compare(leftValue, rightValue);
}

function cellValue(cell: HTMLTableCellElement | undefined): string {
  return cell?.dataset.sortValue ?? cell?.textContent?.trim() ?? "";
}

function parseNumber(value: string): number | null {
  if (!/^-?\d+(?:\.\d+)?$/.test(value)) {
    return null;
  }
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function updateSortIndicators(view: TableViewState): void {
  const headers = elements.topicsBody.closest("table")?.querySelectorAll<HTMLTableCellElement>("thead th") ?? [];
  headers.forEach((header, column) => {
    const active = view.sortColumn === column;
    header.setAttribute("aria-sort", active ? view.sortDirection : "none");
    const button = header.querySelector<HTMLButtonElement>(".table-sort-button");
    if (button) {
      button.dataset.direction = active ? view.sortDirection : "none";
    }
  });
}

function currentView(): TableViewState {
  return viewFor(state.activeScreen);
}
