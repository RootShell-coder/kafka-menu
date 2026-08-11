import {
  executeKSQLStatement,
  previewKSQLStatement,
  runKSQLPullQuery,
  streamKSQLPushQuery,
  terminateKSQLQuery,
} from "../api/ksqldb-client";
import type { KSQLPushComplete, KSQLPushEvent, KSQLQueryRunResponse, KSQLStatementPreviewResponse } from "../api/ksqldb-types";
import { hasCapability } from "./access";
import { appendJSONSyntax } from "./json-syntax";

interface RunnerState {
  abort: AbortController | null;
  paused: boolean;
  resume: (() => void) | null;
  lastPull: KSQLQueryRunResponse | null;
  resultView: "grid" | "json" | "raw";
}

export function bindKSQLWorkspaceRunner(dialog: HTMLDialogElement, input: HTMLTextAreaElement, onExecuted: () => void): void {
  const runner: RunnerState = { abort: null, paused: false, resume: null, lastPull: null, resultView: "grid" };
  const run = required<HTMLButtonElement>(dialog, "[data-run]");
  const pause = required<HTMLButtonElement>(dialog, "[data-pause]");
  const stop = required<HTMLButtonElement>(dialog, "[data-stop]");
  run.addEventListener("click", () => void runSQL(dialog, input.value, runner, onExecuted));
  pause.addEventListener("click", () => togglePause(pause, runner));
  stop.addEventListener("click", () => stopRun(dialog, runner, "Stopped by operator"));
  required<HTMLButtonElement>(dialog, "[data-view-grid]").addEventListener("click", () => renderPullView(dialog, runner, "grid"));
  required<HTMLButtonElement>(dialog, "[data-view-json]").addEventListener("click", () => renderPullView(dialog, runner, "json"));
  required<HTMLButtonElement>(dialog, "[data-view-raw]").addEventListener("click", () => renderPullView(dialog, runner, "raw"));
  required<HTMLButtonElement>(dialog, "[data-export]").addEventListener("click", () => exportPullResult(runner));
  dialog.addEventListener("close", () => {
    runner.abort?.abort();
    runner.resume?.();
    runner.abort = null;
    runner.resume = null;
    runner.paused = false;
  }, { once: true });
}

async function runSQL(dialog: HTMLDialogElement, sql: string, runner: RunnerState, onExecuted: () => void): Promise<void> {
  runner.abort?.abort();
  runner.abort = new AbortController();
  runner.paused = false;
  showResult(dialog, "Running", "Preparing ksqlDB operation");
  clearConfirmation(dialog);
  try {
    const operation = classifySQL(sql);
    if (operation === "pull") await runPull(dialog, sql, runner, runner.abort.signal, onExecuted);
    else if (operation === "push") await runPush(dialog, sql, runner, onExecuted);
    else if (operation === "terminate") await previewTerminate(dialog, sql, runner, onExecuted);
    else await previewStatement(dialog, sql, runner, onExecuted);
  } catch (error) {
    if ((error as DOMException).name !== "AbortError") showError(dialog, error);
  } finally {
    if (!runner.paused) setStreamingButtons(dialog, false);
  }
}

async function runPull(dialog: HTMLDialogElement, sql: string, runner: RunnerState, signal: AbortSignal, onExecuted: () => void): Promise<void> {
  requireCapability("ksqldb.pull_query");
  const response = await runKSQLPullQuery(queryRequest(dialog, sql), signal);
  runner.lastPull = response;
  onExecuted();
  renderPullView(dialog, runner, "grid");
  showResult(dialog, "Pull query result", `${response.rows} rows · ${formatBytes(response.bytes)} · ${response.elapsed_ms} ms${response.truncated ? " · truncated" : ""}`);
}

async function runPush(dialog: HTMLDialogElement, sql: string, runner: RunnerState, onExecuted: () => void): Promise<void> {
  requireCapability("ksqldb.push_query");
  const body = resultBody(dialog);
  runner.lastPull = null;
  required<HTMLElement>(dialog, "[data-result-tools]").hidden = true;
  body.replaceChildren();
  setStreamingButtons(dialog, true);
  showResult(dialog, "Push query stream", "Connected · 0 rows");
  let rows = 0;
  await streamKSQLPushQuery(queryRequest(dialog, sql), {
    data: (event) => {
      renderStreamEvent(body, event);
      if (event.row) rows++;
      showResult(dialog, "Push query stream", `Connected · ${rows} rows`);
    },
    complete: (event) => renderStreamComplete(dialog, event),
    error: (message) => showError(dialog, new Error(message)),
  }, () => waitUntilResumed(runner), runner.abort?.signal);
  onExecuted();
}

async function previewStatement(dialog: HTMLDialogElement, sql: string, runner: RunnerState, onExecuted: () => void): Promise<void> {
  requireCapability("ksqldb.execute");
  const preview = await previewKSQLStatement(sql, runner.abort?.signal);
  showStatementConfirmation(dialog, preview, async (confirmation) => {
    const result = await executeKSQLStatement(sql, confirmation, runner.abort?.signal);
    onExecuted();
    showResult(dialog, `${result.verb} completed`, result.message || "Statement accepted");
    clearConfirmation(dialog);
  });
}

async function previewTerminate(dialog: HTMLDialogElement, sql: string, runner: RunnerState, onExecuted: () => void): Promise<void> {
  requireCapability("ksqldb.terminate");
  const match = /^\s*TERMINATE\s+([A-Za-z_][A-Za-z0-9_]*)\s*;?\s*$/i.exec(sql);
  if (!match) throw new Error("TERMINATE requires one query ID");
  const id = match[1];
  showStatementConfirmation(dialog, { class: "ddl", verb: "TERMINATE", objects: [id], dangerous: true, required_confirmation: `TERMINATE ${id}`, server_time: "" }, async (confirmation) => {
    await terminateKSQLQuery(id, confirmation, runner.abort?.signal);
    onExecuted();
    showResult(dialog, "Query terminated", id);
    clearConfirmation(dialog);
  });
}

function showStatementConfirmation(dialog: HTMLDialogElement, preview: KSQLStatementPreviewResponse, apply: (confirmation: string) => Promise<void>): void {
  const container = required<HTMLElement>(dialog, "[data-confirmation]");
  const input = required<HTMLInputElement>(dialog, "[data-confirmation-input]");
  const button = required<HTMLButtonElement>(dialog, "[data-apply]");
  required<HTMLElement>(dialog, "[data-confirmation-context]").textContent = `${preview.class.toUpperCase()} ${preview.verb} affects ${preview.objects.join(", ") || "session state"}.`;
  required<HTMLElement>(dialog, "[data-required-confirmation]").textContent = preview.required_confirmation;
  input.value = "";
  button.disabled = true;
  button.textContent = preview.verb === "TERMINATE" ? "Terminate query" : "Execute statement";
  container.hidden = false;
  showResult(dialog, "Statement preview", preview.dangerous ? "Dangerous operation requires exact confirmation" : "Review and confirm execution");
  input.oninput = () => { button.disabled = input.value !== preview.required_confirmation; };
  button.onclick = () => void apply(input.value).catch((error) => showError(dialog, error));
  input.focus();
}

function renderGrid(columns: string[], rows: unknown[][]): HTMLElement {
  const wrapper = document.createElement("div");
  wrapper.className = "ksql-result-grid";
  const table = document.createElement("table");
  const head = document.createElement("thead");
  const header = document.createElement("tr");
  for (const column of columns) { const cell = document.createElement("th"); cell.textContent = column; header.append(cell); }
  head.append(header);
  const body = document.createElement("tbody");
  for (const row of rows) {
    const node = document.createElement("tr");
    for (const value of row) { const cell = document.createElement("td"); cell.textContent = displayValue(value); node.append(cell); }
    body.append(node);
  }
  table.append(head, body); wrapper.append(table); return wrapper;
}

function renderPullView(dialog: HTMLDialogElement, runner: RunnerState, view: RunnerState["resultView"]): void {
  const response = runner.lastPull;
  if (!response) return;
  runner.resultView = view;
  const body = resultBody(dialog); body.replaceChildren();
  required<HTMLElement>(dialog, "[data-result-tools]").hidden = false;
  for (const name of ["grid", "json", "raw"] as const) required<HTMLButtonElement>(dialog, `[data-view-${name}]`).classList.toggle("primary", name === view);
  if (view === "grid") { body.append(renderGrid(response.result.columns, response.result.rows)); return; }
  const pre = document.createElement("pre"); pre.className = "ksql-result-json";
  const value = view === "raw" ? response.result.raw : { columns: response.result.columns, rows: response.result.rows };
  appendJSONSyntax(pre, JSON.stringify(value, null, 2)); body.append(pre);
}

function exportPullResult(runner: RunnerState): void {
  const response = runner.lastPull; if (!response) return;
  const value = runner.resultView === "raw" ? response.result.raw : { columns: response.result.columns, rows: response.result.rows };
  const blob = new Blob([JSON.stringify(value, null, 2)], { type: "application/json" });
  const url = URL.createObjectURL(blob); const link = document.createElement("a"); link.href = url; link.download = `ksqldb-result-${Date.now()}.json`; link.click(); URL.revokeObjectURL(url);
}

function displayValue(value: unknown): string {
  if (value === null) return "null";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function renderStreamEvent(target: HTMLElement, event: KSQLPushEvent): void {
  const pre = document.createElement("pre");
  pre.className = event.row ? "ksql-stream-row" : "ksql-stream-header";
  appendJSONSyntax(pre, JSON.stringify(event.payload, null, 2));
  target.append(pre);
  pre.scrollIntoView({ block: "nearest" });
}

function renderStreamComplete(dialog: HTMLDialogElement, event: KSQLPushComplete): void {
  showResult(dialog, "Push query complete", `${event.rows} rows · ${formatBytes(event.bytes)} · ${event.elapsed_ms} ms${event.truncated ? " · truncated" : ""}`);
}

function togglePause(button: HTMLButtonElement, runner: RunnerState): void {
  runner.paused = !runner.paused;
  button.textContent = runner.paused ? "Resume" : "Pause";
  if (!runner.paused) { runner.resume?.(); runner.resume = null; }
}

function waitUntilResumed(runner: RunnerState): Promise<void> {
  if (!runner.paused) return Promise.resolve();
  return new Promise((resolve) => { runner.resume = resolve; });
}

function stopRun(dialog: HTMLDialogElement, runner: RunnerState, summary: string): void {
  runner.abort?.abort(); runner.abort = null; runner.paused = false; runner.resume?.(); runner.resume = null;
  setStreamingButtons(dialog, false); showResult(dialog, "Push query stopped", summary);
}

function setStreamingButtons(dialog: HTMLDialogElement, streaming: boolean): void {
  required<HTMLButtonElement>(dialog, "[data-pause]").hidden = !streaming;
  required<HTMLButtonElement>(dialog, "[data-stop]").hidden = !streaming;
}

function queryRequest(dialog: HTMLDialogElement, sql: string) {
  return { sql, row_limit: Number(required<HTMLInputElement>(dialog, "[data-row-limit]").value), byte_limit: Number(required<HTMLSelectElement>(dialog, "[data-byte-limit]").value) };
}

function classifySQL(sql: string): "pull" | "push" | "statement" | "terminate" {
  const normalized = sql.trim().toUpperCase();
  if (normalized.startsWith("TERMINATE ")) return "terminate";
  if (normalized.startsWith("SELECT ")) return normalized.includes("EMIT CHANGES") ? "push" : "pull";
  return "statement";
}

function requireCapability(name: string): void { if (!hasCapability(name)) throw new Error(`Permission ${name} is required`); }
function resultBody(dialog: HTMLDialogElement): HTMLElement { return required(dialog, "[data-result-body]"); }
function showResult(dialog: HTMLDialogElement, title: string, summary: string): void { const section = required<HTMLElement>(dialog, "[data-results]"); section.hidden = false; required<HTMLElement>(dialog, "[data-result-title]").textContent = title; required<HTMLElement>(dialog, "[data-result-summary]").textContent = summary; }
function showError(dialog: HTMLDialogElement, error: unknown): void { showResult(dialog, "ksqlDB operation failed", error instanceof Error ? error.message : String(error)); }
function clearConfirmation(dialog: HTMLDialogElement): void { required<HTMLElement>(dialog, "[data-confirmation]").hidden = true; }
function formatBytes(value: number): string { return value >= 1048576 ? `${(value / 1048576).toFixed(1)} MiB` : `${value} bytes`; }
function required<T extends Element>(root: ParentNode, selector: string): T { const value = root.querySelector<T>(selector); if (!value) throw new Error(`Missing ${selector}`); return value; }
