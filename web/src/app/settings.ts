import { loadSettings } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";

export async function refreshSettings(): Promise<void> {
  resetSettings();
  const abort = new AbortController();
  state.settingsAbort = abort;
  state.settingsState = "loading";
  state.settingsError = "";
  renderResourceTable();

  try {
    const response = await loadSettings(abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.settingsSections = response.sections ?? [];
    state.selectedSettingKey = firstSettingKey(state.settingsSections);
    state.settingsState = "ready";
    state.settingsError = "";
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.settingsSections = [];
    state.selectedSettingKey = null;
    state.settingsState = "error";
    state.settingsError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.settingsAbort === abort) {
      state.settingsAbort = null;
    }
  }
}

export function resetSettings(): void {
  if (state.settingsAbort) {
    state.settingsAbort.abort();
  }
  state.settingsAbort = null;
  state.settingsSections = [];
  state.selectedSettingKey = null;
  state.settingsState = "idle";
  state.settingsError = "";
}

export function settingKey(section: string, key: string): string {
  return `${section}\u0000${key}`;
}

function firstSettingKey(sections: { name: string; rows: { key: string }[] }[]): string | null {
  for (const section of sections) {
    if (section.rows.length > 0) {
      return settingKey(section.name, section.rows[0].key);
    }
  }
  return null;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
