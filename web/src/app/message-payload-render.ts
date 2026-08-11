import type { MessageDisplayMode } from "../api/types";
import { appendJSONSyntax } from "./json-syntax";

const DISPLAY_LIMIT = 1024 * 1024;
const JSON_TREE_NODE_LIMIT = 2000;

export interface MessagePayload {
  base64?: string;
  decodedJSON?: string;
  decodeError?: string;
  present: boolean;
  size: number;
  truncated?: boolean;
  masked?: boolean;
}

export function appendMessagePayload(
  target: HTMLDListElement,
  label: string,
  payload: MessagePayload,
  requestedMode: MessageDisplayMode,
): void {
  const term = document.createElement("dt");
  const description = document.createElement("dd");
  term.textContent = `${label} · ${modeLabel(requestedMode)}`;
  if (payload.masked) {
    description.textContent = payload.decodedJSON || "Masked by the server policy";
    description.className = "message-payload masked-payload";
    target.append(term, description);
    return;
  }
  if (!payload.present) {
    description.textContent = label === "Value" ? "null (tombstone)" : "null";
    target.append(term, description);
    return;
  }
  if (payload.size === 0 && !payload.base64) {
    description.textContent = "empty (0 bytes)";
    target.append(term, description);
    return;
  }
  const bytes = decodeBase64(payload.base64 ?? "");
  if (!bytes) {
    appendError(description, "Payload contains invalid Base64", payload.base64 ?? "");
  } else {
    renderBytes(description, bytes, requestedMode, payload.decodedJSON);
  }
  if (payload.decodeError) appendHint(description, payload.decodeError, true);
  if (payload.truncated) appendHint(description, `Payload truncated; original size is ${formatBytes(payload.size)}`);
  target.append(term, description);
}

function renderBytes(target: HTMLElement, bytes: Uint8Array, requestedMode: MessageDisplayMode, decodedJSON?: string): void {
  const text = decodeUTF8(bytes);
  const decoded = decodedJSON ? parseJSON(decodedJSON) : null;
  const json = decoded ?? (text === null ? null : parseJSON(text));
  const mode = requestedMode === "auto" ? (json !== null ? "pretty-json" : text !== null ? "raw" : "hex") : requestedMode;
  if (mode === "base64") return appendPre(target, bytesToBase64(bytes));
  if (mode === "hex") return appendPre(target, bytesToHex(bytes));
  if (text === null) return appendError(target, "Payload is not valid UTF-8", bytesToBase64(bytes));
  if (mode === "raw") return appendPre(target, text);
  if (json === null) return appendError(target, "Payload is not valid JSON", text);
  if (mode === "json-tree") {
    const tree = document.createElement("div");
    tree.className = "json-tree";
    renderJSONTree(tree, json, { count: 0 });
    target.append(tree);
    return;
  }
  const pre = document.createElement("pre");
  pre.className = "message-payload";
  appendJSONSyntax(pre, JSON.stringify(json, null, 2));
  target.append(pre);
}

function renderJSONTree(target: HTMLElement, value: unknown, budget: { count: number }): void {
  if (budget.count++ >= JSON_TREE_NODE_LIMIT) {
    target.append(document.createTextNode("… node limit reached"));
    return;
  }
  if (value === null || typeof value !== "object") {
    const scalar = document.createElement("span");
    scalar.className = jsonScalarClass(value);
    scalar.textContent = typeof value === "string" ? JSON.stringify(value) : String(value);
    target.append(scalar);
    return;
  }
  const entries = Array.isArray(value) ? value.map((item, index) => [String(index), item] as const) : Object.entries(value);
  const list = document.createElement("ul");
  for (const [key, child] of entries) {
    const item = document.createElement("li");
    const keyNode = document.createElement("span");
    keyNode.className = "json-key";
    keyNode.textContent = `${key}: `;
    item.append(keyNode);
    renderJSONTree(item, child, budget);
    list.append(item);
    if (budget.count >= JSON_TREE_NODE_LIMIT) break;
  }
  target.append(list);
}

function appendError(target: HTMLElement, message: string, fallback: string): void {
  const error = document.createElement("div");
  error.className = "payload-decode-error";
  error.textContent = message;
  target.append(error);
  if (fallback) appendPre(target, fallback);
}

function appendPre(target: HTMLElement, value: string): void {
  const pre = document.createElement("pre");
  pre.className = "message-payload";
  pre.textContent = value.length > DISPLAY_LIMIT ? `${value.slice(0, DISPLAY_LIMIT)}\n\n[Display limited to 1 MiB]` : value;
  target.append(pre);
}

function appendHint(target: HTMLElement, value: string, error = false): void {
  const hint = document.createElement("div");
  hint.className = error ? "payload-decode-error" : "muted payload-hint";
  hint.textContent = value;
  target.append(hint);
}

function decodeBase64(value: string): Uint8Array | null {
  try {
    const decoded = atob(value);
    return Uint8Array.from(decoded, (character) => character.charCodeAt(0));
  } catch {
    return null;
  }
}

function bytesToBase64(bytes: Uint8Array): string {
  let result = "";
  for (let offset = 0; offset < bytes.length; offset += 0x8000) {
    result += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
  }
  return btoa(result);
}

function bytesToHex(bytes: Uint8Array): string {
  const limited = bytes.subarray(0, Math.min(bytes.length, DISPLAY_LIMIT / 3));
  const output = Array.from(limited, (value) => value.toString(16).padStart(2, "0")).join(" ");
  return limited.length < bytes.length ? `${output}\n\n[Display limited to 1 MiB]` : output;
}

function decodeUTF8(bytes: Uint8Array): string | null {
  try { return new TextDecoder("utf-8", { fatal: true }).decode(bytes); } catch { return null; }
}

function parseJSON(value: string): unknown | null {
  try { return JSON.parse(value) as unknown; } catch { return null; }
}

function jsonScalarClass(value: unknown): string {
  if (value === null) return "json-null";
  if (typeof value === "string") return "json-string";
  if (typeof value === "boolean") return "json-boolean";
  if (typeof value === "number") return "json-number";
  return "";
}

function modeLabel(mode: MessageDisplayMode): string {
  return ({ auto: "Auto", "json-tree": "JSON tree", "pretty-json": "Pretty JSON", raw: "Raw UTF-8", hex: "Hex", base64: "Base64" })[mode];
}

function formatBytes(value: number): string {
  return `${value.toLocaleString()} byte${value === 1 ? "" : "s"}`;
}
