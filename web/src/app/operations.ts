import { loadOperations } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshOperations(): Promise<void> {
  resetOperations();
  const abort = new AbortController();
  state.operationsAbort = abort;
  state.operationsState = "loading";
  configureServerTable(0, "", ["updated", "", "", "", ""], () => void refreshOperations(), "descending", "operations");
  renderResourceTable();
  try {
		const page = serverTableRequest();
		const response = await loadOperations({ ...page, filter: state.filter, sort: "updated", order: page.order }, abort.signal);
    if (abort.signal.aborted) return;
    state.operations = response.operations ?? [];
    state.selectedOperationID = state.operations.some((item) => item.id === state.selectedOperationID) ? state.selectedOperationID : state.operations[0]?.id ?? null;
    state.operationsState = "ready";
    state.operationsError = "";
		configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["updated", "", "", "", ""], () => void refreshOperations(), undefined, "operations");
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.operations = [];
    state.selectedOperationID = null;
    state.operationsState = "error";
    state.operationsError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.operationsAbort === abort) state.operationsAbort = null;
    renderResourceTable();
  }
}

export function resetOperations(): void {
  state.operationsAbort?.abort();
  state.operationsAbort = null;
  state.operations = [];
  state.selectedOperationID = null;
  state.operationsState = "idle";
  state.operationsError = "";
}
