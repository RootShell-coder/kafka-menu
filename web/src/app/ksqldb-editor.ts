import { formatKSQL, highlightKSQL } from "./ksqldb-syntax";
import { activeKSQLTab, addKSQLTab, closeKSQLTab, commitKSQLTab, duplicateKSQLTab, isKSQLTabDirty, loadKSQLWorkspace, migrateKSQLWorkspace, saveKSQLWorkspace, type KSQLWorkspaceState } from "./ksqldb-workspace-state";
import { state } from "./state";
import { bindKSQLWorkspaceRunner } from "./ksqldb-workspace-runner";
import { openKSQLCreateWizard } from "./ksqldb-create-wizard";

export function openKSQLDBEditor(): void {
  const existing = document.querySelector<HTMLDialogElement>(".ksql-editor-dialog");
  if (existing) { existing.showModal(); existing.querySelector<HTMLTextAreaElement>('[name="sql"]')?.focus(); return; }
  const dialog = createWorkspaceDialog();
  const clusterID = state.data?.active_cluster.id ?? "default";
  const endpointID = state.selectedKSQLEndpointID ?? "legacy";
  const workspaceScope = `${clusterID}.${endpointID}`;
  if (endpointID !== "legacy") migrateKSQLWorkspace(`${clusterID}.legacy`, workspaceScope);
  const workspace = loadKSQLWorkspace(workspaceScope, selectedTemplate());
  document.body.append(dialog);
  configureEndpointLimits(dialog);
  bindWorkspace(dialog, workspace, workspaceScope);
  dialog.addEventListener("close", () => dialog.remove(), { once: true });
  dialog.showModal();
  dialog.querySelector<HTMLTextAreaElement>('[name="sql"]')!.focus();
}

function createWorkspaceDialog(): HTMLDialogElement {
  const dialog = document.createElement("dialog"); dialog.className = "editor-dialog ksql-editor-dialog";
  dialog.innerHTML = `<form method="dialog" class="editor-form ksql-editor-form">
    <header><div><h2>ksqlDB SQL workspace</h2><p>Cluster-scoped query tabs with syntax highlighting and restored browser-session drafts.</p></div></header>
    <div class="ksql-tabs"><div data-tabs role="tablist" aria-label="SQL query tabs"></div><button type="button" data-new title="New tab (Ctrl+Alt+T)">+</button></div>
    <div class="ksql-editor-toolbar"><button type="button" data-create-wizard>Create stream/table</button><button type="button" data-template>Selected object template</button><button type="button" data-format>Format SQL</button><button type="button" data-duplicate>Duplicate tab</button><button type="button" data-save>Save draft</button><select data-history aria-label="Saved draft history"><option value="">Saved history</option></select><span data-position>Ln 1, Col 1</span></div>
    <div class="ksql-run-toolbar"><label>Row limit <input data-row-limit type="number" min="1" max="500" value="100"></label><label>Data limit <select data-byte-limit><option value="1048576">1 MiB</option><option value="4194304" selected>4 MiB</option><option value="16777216">16 MiB</option><option value="33554432">32 MiB</option></select></label><label class="ksql-history-opt-in"><input data-record-history type="checkbox"> Save executed SQL in this browser session</label><button type="button" class="primary" data-run>Preview / run</button><button type="button" data-pause hidden>Pause</button><button type="button" data-stop hidden>Stop</button></div>
    <div class="ksql-code-editor" aria-label="ksqlDB SQL code editor"><pre class="ksql-line-numbers" aria-hidden="true">1</pre><div class="ksql-code-layer"><pre data-highlight aria-hidden="true"></pre><textarea name="sql" aria-label="SQL code" spellcheck="false" autocapitalize="off" autocomplete="off"></textarea></div></div>
    <p class="form-help">Tab inserts two spaces. Ctrl+S saves the active draft; Ctrl+Alt+T opens a tab; Ctrl+Shift+Enter formats SQL. Drafts are isolated by selected cluster.</p>
    <section class="ksql-results" data-results hidden><header><strong data-result-title>Result</strong><span data-result-summary></span><div class="ksql-result-tools" data-result-tools hidden><button type="button" data-view-grid>Grid</button><button type="button" data-view-json>Pretty JSON</button><button type="button" data-view-raw>Raw</button><button type="button" data-export>Export</button></div></header><div data-result-body></div><div class="ksql-confirmation" data-confirmation hidden><p data-confirmation-context></p><label>Type exactly <code data-required-confirmation></code><input data-confirmation-input autocomplete="off"></label><button type="button" class="danger" data-apply>Execute statement</button></div></section>
    <footer class="dialog-actions ksql-editor-actions"><span data-workspace-status></span><button type="button" data-close>Close</button></footer>
  </form>`;
  return dialog;
}

function configureEndpointLimits(dialog: HTMLDialogElement): void {
  const endpoint = state.ksqlEndpoints.find((item) => item.id === state.selectedKSQLEndpointID);
  if (!endpoint) return;
  const rows = dialog.querySelector<HTMLInputElement>("[data-row-limit]")!;
  rows.max = String(endpoint.row_limit);
  rows.value = String(Math.min(Number(rows.value), endpoint.row_limit));
  rows.title = `Endpoint maximum: ${endpoint.row_limit} rows`;
  const bytes = dialog.querySelector<HTMLSelectElement>("[data-byte-limit]")!;
  for (const option of bytes.options) option.disabled = Number(option.value) > endpoint.byte_limit;
  const allowed = [...bytes.options].filter((option) => !option.disabled);
  if (!allowed.length) {
    bytes.add(new Option(`${endpoint.byte_limit} bytes`, String(endpoint.byte_limit), true, true), 0);
  } else {
    const preferred = allowed.filter((option) => Number(option.value) <= (4 << 20)).at(-1) ?? allowed[0];
    bytes.value = preferred.value;
  }
  bytes.title = `Endpoint maximum: ${endpoint.byte_limit} bytes`;
}

function bindWorkspace(dialog: HTMLDialogElement, workspace: KSQLWorkspaceState, clusterID: string): void {
  const input = dialog.querySelector<HTMLTextAreaElement>('[name="sql"]')!;
  const highlight = dialog.querySelector<HTMLElement>("[data-highlight]")!;
  const numbers = dialog.querySelector<HTMLElement>(".ksql-line-numbers")!;
  const position = dialog.querySelector<HTMLElement>("[data-position]")!;
  const persist = () => saveKSQLWorkspace(clusterID, workspace);
  const renderEditor = () => {
    const tab = activeKSQLTab(workspace); input.value = tab.sql;
    highlight.innerHTML = highlightKSQL(input.value) + (input.value.endsWith("\n") ? "\n" : "");
    numbers.textContent = Array.from({ length: Math.max(1, input.value.split("\n").length) }, (_, index) => String(index + 1)).join("\n");
    syncEditorScroll(input, highlight, numbers); updatePosition(input, position); renderTabs(dialog, workspace, renderEditor, persist); renderHistory(dialog, tab); persist();
  };
  const updateSource = () => {
    activeKSQLTab(workspace).sql = input.value;
    highlight.innerHTML = highlightKSQL(input.value) + (input.value.endsWith("\n") ? "\n" : "");
    numbers.textContent = Array.from({ length: Math.max(1, input.value.split("\n").length) }, (_, index) => String(index + 1)).join("\n");
    updatePosition(input, position); renderTabs(dialog, workspace, renderEditor, persist); persist();
  };
  input.addEventListener("input", updateSource);
  input.addEventListener("scroll", () => syncEditorScroll(input, highlight, numbers));
  input.addEventListener("click", () => updatePosition(input, position));
  input.addEventListener("keyup", () => updatePosition(input, position));
  input.addEventListener("keydown", (event) => handleShortcut(event, input, workspace, renderEditor, updateSource));
  dialog.querySelector("[data-close]")?.addEventListener("click", () => dialog.close());
  dialog.querySelector("[data-new]")?.addEventListener("click", () => { addKSQLTab(workspace, selectedTemplate()); renderEditor(); input.focus(); });
  dialog.querySelector("[data-duplicate]")?.addEventListener("click", () => { duplicateKSQLTab(workspace, activeKSQLTab(workspace)); renderEditor(); input.focus(); });
  dialog.querySelector("[data-template]")?.addEventListener("click", () => { input.value = selectedTemplate(); updateSource(); input.focus(); });
  dialog.querySelector("[data-format]")?.addEventListener("click", () => { input.value = formatKSQL(input.value); updateSource(); input.focus(); });
  dialog.querySelector("[data-save]")?.addEventListener("click", () => { commitKSQLTab(activeKSQLTab(workspace)); renderEditor(); input.focus(); });
  dialog.querySelector<HTMLSelectElement>("[data-history]")?.addEventListener("change", (event) => {
    const index = Number((event.currentTarget as HTMLSelectElement).value); const revision = activeKSQLTab(workspace).history[index];
    if (revision) { input.value = revision.sql; updateSource(); input.focus(); }
  });
  const recordHistory = dialog.querySelector<HTMLInputElement>("[data-record-history]")!;
  recordHistory.checked = workspace.recordHistory;
  recordHistory.addEventListener("change", () => { workspace.recordHistory = recordHistory.checked; persist(); });
  bindKSQLWorkspaceRunner(dialog, input, () => {
    if (!workspace.recordHistory) return;
    commitKSQLTab(activeKSQLTab(workspace));
    renderEditor();
  });
  dialog.querySelector<HTMLButtonElement>("[data-create-wizard]")!.onclick = () => openKSQLCreateWizard((sql) => { input.value = sql; input.dispatchEvent(new Event("input", { bubbles: true })); input.focus(); });
  renderEditor();
}

function renderTabs(dialog: HTMLDialogElement, workspace: KSQLWorkspaceState, renderEditor: () => void, persist: () => void): void {
  const container = dialog.querySelector<HTMLElement>("[data-tabs]")!; container.replaceChildren();
  for (const tab of workspace.tabs) {
    const item = document.createElement("div"); item.className = `ksql-tab${tab.id === workspace.activeID ? " active" : ""}`;
    const select = document.createElement("button"); select.type = "button"; select.role = "tab"; select.ariaSelected = String(tab.id === workspace.activeID); select.textContent = `${isKSQLTabDirty(tab) ? "● " : ""}${tab.title}`;
    select.addEventListener("click", () => { workspace.activeID = tab.id; renderEditor(); });
    const rename = document.createElement("button"); rename.type = "button"; rename.className = "ksql-tab-rename-button"; rename.textContent = "✎"; rename.title = `Rename ${tab.title}`;
    rename.addEventListener("click", () => renameTab(item, tab, renderEditor, persist));
    const close = document.createElement("button"); close.type = "button"; close.className = "ksql-tab-close"; close.textContent = "×"; close.title = `Close ${tab.title}`;
    close.addEventListener("click", () => { closeKSQLTab(workspace, tab.id); renderEditor(); }); item.append(select, rename, close); container.append(item);
  }
  const dirty = workspace.tabs.filter(isKSQLTabDirty).length;
  dialog.querySelector<HTMLElement>("[data-workspace-status]")!.textContent = `${workspace.tabs.length} tab${workspace.tabs.length === 1 ? "" : "s"} · ${dirty} unsaved`;
}

function renderHistory(dialog: HTMLDialogElement, tab: ReturnType<typeof activeKSQLTab>): void {
  const select = dialog.querySelector<HTMLSelectElement>("[data-history]")!; select.replaceChildren(new Option("Saved history", ""));
  tab.history.forEach((revision, index) => select.add(new Option(`${new Date(revision.savedAt).toLocaleTimeString()} · revision ${index + 1}`, String(index))));
  select.disabled = tab.history.length === 0;
}

function renameTab(container: HTMLElement, tab: ReturnType<typeof activeKSQLTab>, renderEditor: () => void, persist: () => void): void {
  const input = document.createElement("input"); input.className = "ksql-tab-rename"; input.value = tab.title; container.replaceChildren(input); input.focus(); input.select();
  const finish = () => { tab.title = input.value.trim().slice(0, 80) || tab.title; persist(); renderEditor(); };
  input.addEventListener("blur", finish, { once: true }); input.addEventListener("keydown", (event) => { if (event.key === "Enter" || event.key === "Escape") input.blur(); });
}

function handleShortcut(event: KeyboardEvent, input: HTMLTextAreaElement, workspace: KSQLWorkspaceState, renderEditor: () => void, updateSource: () => void): void {
  if (event.key === "Tab") { event.preventDefault(); input.setRangeText("  ", input.selectionStart, input.selectionEnd, "end"); updateSource(); return; }
  if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "s") { event.preventDefault(); commitKSQLTab(activeKSQLTab(workspace)); renderEditor(); return; }
  if ((event.ctrlKey || event.metaKey) && event.altKey && event.key.toLowerCase() === "t") { event.preventDefault(); addKSQLTab(workspace, selectedTemplate()); renderEditor(); return; }
  if ((event.ctrlKey || event.metaKey) && event.shiftKey && event.key === "Enter") { event.preventDefault(); input.value = formatKSQL(input.value); updateSource(); }
}

function syncEditorScroll(input: HTMLTextAreaElement, highlight: HTMLElement, numbers: HTMLElement): void { highlight.scrollTop = input.scrollTop; highlight.scrollLeft = input.scrollLeft; numbers.scrollTop = input.scrollTop; }
function updatePosition(input: HTMLTextAreaElement, target: HTMLElement): void { const before = input.value.slice(0, input.selectionStart).split("\n"); target.textContent = `Ln ${before.length}, Col ${before.at(-1)!.length + 1}`; }
function selectedTemplate(): string { const object = state.ksqlObjects.find((item) => item.name === state.selectedKSQLObjectName); if (!object) return "SELECT *\nFROM STREAM_NAME\nLIMIT 100;"; if (["STREAM", "TABLE"].includes(object.kind.toUpperCase())) return `SELECT *\nFROM ${object.name}\nLIMIT 100;`; if (object.kind.toUpperCase() === "QUERY") return `EXPLAIN ${object.name};`; return `DESCRIBE EXTENDED ${object.name};`; }
