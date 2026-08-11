import { loadBrokerConfigs, loadBrokerStorage } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshBrokerStorage(): Promise<void> {
  if (state.selectedBroker === null) return;
  state.brokerDetailsAbort?.abort();
  const abort = new AbortController();
  state.brokerDetailsAbort = abort;
  const brokerID = state.selectedBroker;
  const table = serverTableRequest();
  state.brokerStorageState = "loading";
  state.brokerStorageError = "";
  renderResourceTable();
  try {
    const response = await loadBrokerStorage(brokerID, table.pageSize, table.pageToken, abort.signal);
    if (abort.signal.aborted || state.selectedBroker !== brokerID || state.brokerView !== "storage") return;
    state.brokerStorage = response.replicas ?? [];
    state.brokerStorageTotal = response.total;
    configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["", "", "", "", "", "", ""], () => void refreshBrokerStorage(), undefined, "brokers");
    state.brokerStorageError = response.error_message ?? "";
    state.brokerStorageState = state.brokerStorageError ? "error" : "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.brokerStorageState = "error";
    state.brokerStorageError = error instanceof Error ? error.message : String(error);
  }
  if (state.brokerDetailsAbort === abort) state.brokerDetailsAbort = null;
  renderResourceTable();
}

export async function refreshBrokerConfigs(): Promise<void> {
  if (state.selectedBroker === null) return;
  state.brokerDetailsAbort?.abort();
  const abort = new AbortController();
  state.brokerDetailsAbort = abort;
  const brokerID = state.selectedBroker;
  const table = serverTableRequest();
  state.brokerConfigsState = "loading";
  state.brokerConfigsError = "";
  renderResourceTable();
  try {
    const response = await loadBrokerConfigs(brokerID, state.filter, table.pageSize, table.pageToken, abort.signal);
    if (abort.signal.aborted || state.selectedBroker !== brokerID || state.brokerView !== "configs") return;
    state.brokerConfigs = response.configs ?? [];
    state.brokerConfigsTotal = response.total;
    if (!state.brokerConfigs.some((item) => item.broker_id === state.selectedBroker && item.name === state.selectedBrokerConfigName)) {
      state.selectedBrokerConfigName = state.brokerConfigs[0]?.name ?? null;
    }
    state.brokerConfigsError = response.error_message ?? "";
    configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["", "", "", "", "", "", ""], () => void refreshBrokerConfigs(), undefined, "brokers");
    state.brokerConfigsState = state.brokerConfigsError ? "error" : "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.brokerConfigsState = "error";
    state.brokerConfigsError = error instanceof Error ? error.message : String(error);
  }
  if (state.brokerDetailsAbort === abort) state.brokerDetailsAbort = null;
  renderResourceTable();
}
