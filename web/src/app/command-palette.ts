import { loadConsumerGroups, loadIdentityPrincipals, loadKafkaConnectors, loadKSQLObjects, loadSchemaSubjects, loadTopics } from "../api/client";
import { canAccessScreen } from "./access";
import { elements } from "./dom";
import { screenFromNavigationKey } from "./navigation-render";
import { navigateToScreen } from "./routing";
import { type ScreenKey, state } from "./state";

type ResultKind = "command" | "topic" | "consumer-group" | "schema" | "connector" | "ksql" | "user";
interface PaletteResult { kind: ResultKind; label: string; context: string; screen: ScreenKey; value?: string; key?: string; }

let dialog: HTMLDialogElement;
let input: HTMLInputElement;
let list: HTMLDivElement;
let status: HTMLParagraphElement;
let results: PaletteResult[] = [];
let selectedIndex = 0;
let timer = 0;
let abort: AbortController | null = null;

export function bindCommandPalette(): void {
  buildPalette();
  addOpenButton();
  window.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
      event.preventDefault(); openPalette();
    }
  });
}

function buildPalette(): void {
  dialog = document.createElement("dialog");
  dialog.className = "command-palette";
  dialog.setAttribute("aria-label", "Command palette");
  dialog.innerHTML = `<div class="command-palette-search"><span aria-hidden="true">⌕</span><input type="search" autocomplete="off" spellcheck="false" placeholder="Search topics, groups, schemas, connectors, ksqlDB or users" aria-label="Search all resources"><kbd>Esc</kbd></div><p class="command-palette-status" aria-live="polite"></p><div class="command-palette-results" role="listbox"></div><footer><span>↑↓ select</span><span>Enter open</span><span>Ctrl K toggle</span></footer>`;
  document.body.append(dialog);
  input = dialog.querySelector("input")!;
  list = dialog.querySelector("[role=listbox]")!;
  status = dialog.querySelector(".command-palette-status")!;
  input.addEventListener("input", scheduleSearch);
  input.addEventListener("keydown", handleKeys);
  dialog.addEventListener("click", (event) => {
    const target = event.target instanceof Element ? event.target.closest<HTMLElement>("[data-result-index]") : null;
    if (target) activate(Number(target.dataset.resultIndex));
  });
  dialog.addEventListener("close", () => { abort?.abort(); window.clearTimeout(timer); });
}

function addOpenButton(): void {
  const host = document.querySelector(".identity-actions");
  if (!host) return;
  const button = document.createElement("button");
  button.type = "button"; button.className = "identity-button command-palette-open";
  button.textContent = "Search"; button.title = "Search all resources (Ctrl+K)";
  button.addEventListener("click", openPalette); host.prepend(button);
}

function openPalette(): void {
  if (dialog.open) return dialog.close();
  input.value = ""; showCommands(""); dialog.showModal(); input.focus();
}

function scheduleSearch(): void {
  window.clearTimeout(timer); abort?.abort();
  const query = input.value.trim();
  if (query.length < 2) { showCommands(query); return; }
  status.textContent = "Searching permitted resources…";
  timer = window.setTimeout(() => void searchResources(query), 250);
}

async function searchResources(query: string): Promise<void> {
  const request = { pageSize: 8, pageToken: "", filter: query, sort: "name", order: "asc" as const };
  const controller = new AbortController(); abort = controller;
  const settled = await Promise.allSettled([
    loadTopics(request, controller.signal),
    loadConsumerGroups({ ...request, sort: "group_id" }, controller.signal),
    loadSchemaSubjects(request, controller.signal),
    loadKafkaConnectors(request, controller.signal),
    loadKSQLObjects(request, controller.signal),
    loadIdentityPrincipals({ ...request, sort: "email" }, controller.signal),
  ]);
  if (controller.signal.aborted || input.value.trim() !== query) return;
  const found: PaletteResult[] = commandResults(query);
  const value = <T>(index: number): T | null => settled[index]?.status === "fulfilled" ? settled[index].value as T : null;
  value<Awaited<ReturnType<typeof loadTopics>>>(0)?.topics.forEach((row) => found.push(result("topic", row.name, "Topic", "topics", row.name)));
  value<Awaited<ReturnType<typeof loadConsumerGroups>>>(1)?.groups.forEach((row) => found.push(result("consumer-group", row.group_id, "Consumer group", "consumer-groups", row.group_id)));
  value<Awaited<ReturnType<typeof loadSchemaSubjects>>>(2)?.subjects.forEach((row) => found.push(result("schema", row.name, `Schema · ${row.schema_type || "unknown"}`, "schema-registry", row.name)));
  value<Awaited<ReturnType<typeof loadKafkaConnectors>>>(3)?.connectors.forEach((row) => found.push(result("connector", row.name, `Connector · ${row.lifecycle}`, "kafka-connect", row.name)));
  value<Awaited<ReturnType<typeof loadKSQLObjects>>>(4)?.objects.forEach((row) => found.push(result("ksql", row.name, `ksqlDB · ${row.kind}`, "ksql", row.name)));
  value<Awaited<ReturnType<typeof loadIdentityPrincipals>>>(5)?.principals.forEach((row) => found.push({ ...result("user", row.email || row.username || row.id, `User · ${row.source}`, "users", row.id), key: `${row.source}\u0000${row.id}` }));
  renderResults(found, found.length ? `${found.length} permitted results` : "No permitted resources found");
}

function showCommands(query: string): void {
  const commands = commandResults(query);
  renderResults(commands, query ? "Type at least 2 characters to search resources" : "Navigate or search across the active cluster");
}

function commandResults(query: string): PaletteResult[] {
  const normalized = query.toLowerCase();
  return (state.data?.navigation ?? []).flatMap((item) => {
    const screen = screenFromNavigationKey(item.key);
    if (!screen || !canAccessScreen(screen) || (normalized && !item.label.toLowerCase().includes(normalized))) return [];
    return [{ kind: "command" as const, label: item.label, context: `Navigate · ${item.group}`, screen }];
  });
}

function result(kind: ResultKind, label: string, context: string, screen: ScreenKey, value: string): PaletteResult { return { kind, label, context, screen, value }; }

function renderResults(next: PaletteResult[], message: string): void {
  results = next.slice(0, 40); selectedIndex = 0; status.textContent = message;
  list.replaceChildren(...results.map((item, index) => {
    const button = document.createElement("button");
    button.type = "button"; button.role = "option"; button.dataset.resultIndex = String(index);
    button.setAttribute("aria-selected", String(index === selectedIndex));
    const label = document.createElement("strong"); label.textContent = item.label;
    const context = document.createElement("span"); context.textContent = item.context;
    button.append(label, context); return button;
  }));
}

function handleKeys(event: KeyboardEvent): void {
  if (event.key === "Escape") { event.preventDefault(); dialog.close(); return; }
  if (event.key === "ArrowDown" || event.key === "ArrowUp") {
    event.preventDefault(); selectResult(selectedIndex + (event.key === "ArrowDown" ? 1 : -1)); return;
  }
  if (event.key === "Enter" && results.length) { event.preventDefault(); activate(selectedIndex); }
}

function selectResult(index: number): void {
  selectedIndex = (index + results.length) % results.length;
  list.querySelectorAll<HTMLElement>("[role=option]").forEach((row, current) => row.setAttribute("aria-selected", String(current === selectedIndex)));
  list.querySelector<HTMLElement>(`[data-result-index="${selectedIndex}"]`)?.scrollIntoView({ block: "nearest" });
}

function activate(index: number): void {
  const item = results[index]; if (!item) return;
  if (item.kind === "topic") { state.selectedTopic = item.value ?? null; state.topicWorkspaceView = "overview"; }
  if (item.kind === "consumer-group") state.selectedGroup = item.value ?? null;
  if (item.kind === "schema") state.selectedSchemaSubject = item.value ?? null;
  if (item.kind === "connector") state.selectedConnectorName = item.value ?? null;
  if (item.kind === "ksql") state.selectedKSQLObjectName = item.value ?? null;
  if (item.kind === "user") state.selectedIdentityPrincipalKey = item.key ?? null;
  dialog.close(); navigateToScreen(item.screen); window.dispatchEvent(new PopStateEvent("popstate"));
  state.filter = item.kind === "command" ? "" : item.value ?? "";
  elements.topicFilter.value = state.filter;
}
