import { watchOperations } from "../api/watch";
import { sessionContextInvalidatedEvent } from "./events";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { refreshOperations } from "./operations";
import { serverTableIsFirstPage } from "./table-view";

export function startOperationWatch(): void {
  stopOperationWatch();
  state.operationWatch.state = "connecting";
  state.operationWatch.errorMessage = "";
  state.operationWatch.connection = watchOperations(
    (progress) => {
      state.operationsState = progress.note ? "error" : "ready";
      state.operationsError = progress.note ?? "";
      state.operationWatch.state = progress.note ? "stale" : "live";
      state.operationWatch.lastUpdate = new Date(progress.server_time);
      state.operationWatch.errorMessage = progress.note ?? "";
			if (state.activeScreen === "operations") {
				if (serverTableIsFirstPage()) {
					const current = state.operations.map((item) => `${item.id}:${item.status}:${item.updated_at}`).join("|");
					const next = (progress.operations ?? []).slice(0, state.operations.length).map((item) => `${item.id}:${item.status}:${item.updated_at}`).join("|");
					if (current !== next) void refreshOperations();
				} else {
					const updates = new Map((progress.operations ?? []).map((item) => [item.id, item]));
					state.operations = state.operations.map((item) => updates.get(item.id) ?? item);
					renderResourceTable();
				}
			}
    },
    (message) => {
      state.operationWatch.state = state.operationWatch.lastUpdate ? "stale" : "error";
      state.operationWatch.errorMessage = message;
      if (state.activeScreen === "operations" && state.operations.length === 0) {
        state.operationsState = "error";
        state.operationsError = message;
        renderResourceTable();
      }
    },
    (invalidation) => window.dispatchEvent(new CustomEvent(sessionContextInvalidatedEvent, { detail: { reason: invalidation.reason } })),
  );
}

export function stopOperationWatch(): void {
  state.operationWatch.connection?.close();
  state.operationWatch.connection = null;
  state.operationWatch.state = "idle";
  state.operationWatch.lastUpdate = null;
  state.operationWatch.errorMessage = "";
}
