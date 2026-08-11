import { loadReassignments } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshReassignments(): Promise<void> {
  resetReassignments();
  const abort = new AbortController();
  state.reassignmentsAbort = abort;
  state.reassignmentsState = "loading";
  state.reassignmentsError = "";
  renderResourceTable();

  try {
		const response = await loadReassignments({ ...serverTableRequest(), filter: state.filter }, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.reassignments = response.reassignments ?? [];
    state.selectedReassignmentKey = state.reassignments[0] ? reassignmentKey(state.reassignments[0]) : null;
    state.reassignmentsState = response.error_message ? "error" : "ready";
    state.reassignmentsError = response.error_message ?? "";
		configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["topic", "partition", "partition", "partition", "partition"], () => void refreshReassignments(), undefined, "reassignments");
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.reassignments = [];
    state.selectedReassignmentKey = null;
    state.reassignmentsState = "error";
    state.reassignmentsError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.reassignmentsAbort === abort) {
      state.reassignmentsAbort = null;
    }
  }
}

export function resetReassignments(): void {
  if (state.reassignmentsAbort) {
    state.reassignmentsAbort.abort();
  }
  state.reassignmentsAbort = null;
  state.reassignments = [];
  state.selectedReassignmentKey = null;
  state.reassignmentsState = "idle";
  state.reassignmentsError = "";
}

export function reassignmentKey(reassignment: { topic: string; partition: number }): string {
  return `${reassignment.topic}\u0000${reassignment.partition}`;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
