import { loadQuotas } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshQuotas(): Promise<void> {
  resetQuotas();
  const abort = new AbortController();
  state.quotasAbort = abort;
  state.quotasState = "loading";
  state.quotasError = "";
  renderResourceTable();

  try {
		const response = await loadQuotas({ ...serverTableRequest(), filter: state.filter }, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.quotas = response.quotas ?? [];
    state.selectedQuotaKey = state.quotas[0] ? quotaKey(state.quotas[0]) : null;
    state.quotasState = response.error_message ? "error" : "ready";
    state.quotasError = response.error_message ?? "";
		configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["entity", "config", "value"], () => void refreshQuotas(), undefined, "quotas");
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.quotas = [];
    state.selectedQuotaKey = null;
    state.quotasState = "error";
    state.quotasError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.quotasAbort === abort) {
      state.quotasAbort = null;
    }
  }
}

export function resetQuotas(): void {
  if (state.quotasAbort) {
    state.quotasAbort.abort();
  }
  state.quotasAbort = null;
  state.quotas = [];
  state.selectedQuotaKey = null;
  state.quotasState = "idle";
  state.quotasError = "";
}

export function quotaKey(quota: { entity: string; config_key: string }): string {
  return `${quota.entity}\u0000${quota.config_key}`;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
