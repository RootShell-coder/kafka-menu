import type { MessageDisplayMode } from "../api/types";
import { state } from "./state";

const validModes = new Set<MessageDisplayMode>(["auto", "json-tree", "pretty-json", "raw", "hex", "base64"]);

export function restoreMessageDisplayPreferences(): void {
  state.messageKeyDisplayMode = storedMode("key", state.messageKeyDisplayMode);
  state.messageValueDisplayMode = storedMode("value", state.messageValueDisplayMode);
}

export function setMessageDisplayMode(field: "key" | "value", mode: MessageDisplayMode): void {
  if (field === "key") state.messageKeyDisplayMode = mode;
  else state.messageValueDisplayMode = mode;
  try { localStorage.setItem(storageKey(field), mode); } catch { /* browser storage may be disabled */ }
}

export function nextInlineDisplayMode(mode: MessageDisplayMode): MessageDisplayMode {
  if (mode === "raw") return "base64";
  if (mode === "base64") return "pretty-json";
  return "raw";
}

export function displayModeLabel(mode: MessageDisplayMode): string {
  return ({ auto: "Auto", "json-tree": "JSON tree", "pretty-json": "Pretty JSON", raw: "Text", hex: "Hex", base64: "Base64" })[mode];
}

function storedMode(field: "key" | "value", fallback: MessageDisplayMode): MessageDisplayMode {
  try {
    const value = localStorage.getItem(storageKey(field)) as MessageDisplayMode | null;
    return value && validModes.has(value) ? value : fallback;
  } catch {
    return fallback;
  }
}

function storageKey(field: "key" | "value"): string {
  return `kafkamenu.message.${field}-display-mode`;
}
