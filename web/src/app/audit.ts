import { loadAuditEvents } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshAudit(): Promise<void> {
  state.auditAbort?.abort();
  const abort = new AbortController();
  state.auditAbort = abort;
  state.auditState = "loading";
  state.auditError = "";
  renderResourceTable();
  try {
    const response = await loadAuditEvents({ ...serverTableRequest(), filter: state.filter, ...state.auditFilters }, abort.signal);
    if (abort.signal.aborted || state.activeScreen !== "audit") return;
    state.auditEvents = response.events ?? [];
    if (!state.auditEvents.some((event) => String(event.id) === state.selectedAuditEventKey)) {
      state.selectedAuditEventKey = state.auditEvents[0] ? String(state.auditEvents[0].id) : null;
    }
    state.auditState = "ready";
    configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["updated", "", "", "", "", ""], () => void refreshAudit(), undefined, "audit");
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.auditEvents = [];
    state.auditState = "error";
    state.auditError = error instanceof Error ? error.message : String(error);
    renderResourceTable();
  } finally {
    if (state.auditAbort === abort) state.auditAbort = null;
  }
}
