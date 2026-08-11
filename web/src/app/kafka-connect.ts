import { loadKafkaConnectors, loadKafkaConnectPlugins, loadKafkaConnectWorker, loadPlatformEndpoints, selectPlatformEndpoint } from "../api/client";
import { renderResourceTable, setStatus } from "./render";
import { state } from "./state";
import { clearServerTable, configureServerTable, resetCurrentTablePage, serverTableRequest } from "./table-view";
import { elements } from "./dom";
import { refreshKafkaConnectCatalog, resetKafkaConnectCatalog } from "./kafka-connect-catalog";

export type KafkaConnectView = "connectors" | "plugins";

let connectView: KafkaConnectView = "connectors";
const viewFilters: Record<KafkaConnectView, string> = { connectors: "", plugins: "" };
let connectContextLoaded = false;

export function kafkaConnectView(): KafkaConnectView {
  return connectView;
}

export async function refreshKafkaConnect(): Promise<void> {
  if (connectView === "plugins") {
    await refreshKafkaConnectCatalog();
    return;
  }
  if (!connectContextLoaded) await refreshKafkaConnectContext();
  else await refreshKafkaConnectStatus();
}

async function refreshKafkaConnectContext(): Promise<void> {
  const endpoints = state.connectEndpoints;
  const selectedEndpointID = state.selectedConnectEndpointID;
  const previousConnector = state.selectedConnectorName;
  resetKafkaConnect();
  state.connectEndpoints = endpoints;
  state.selectedConnectEndpointID = selectedEndpointID;
  const abort = new AbortController();
  state.connectAbort = abort;
  state.connectState = "loading";
  renderResourceTable();
  try {
    const [endpointResponse, connectors, plugins, worker] = await Promise.all([
      loadPlatformEndpoints("kafka_connect", abort.signal),
      loadKafkaConnectors({ ...serverTableRequest(), filter: state.filter }, abort.signal),
      loadKafkaConnectPlugins(abort.signal),
      loadKafkaConnectWorker(abort.signal),
    ]);
    if (abort.signal.aborted) return;
    state.connectEndpoints = endpointResponse.endpoints ?? [];
    state.selectedConnectEndpointID = state.connectEndpoints.find((endpoint) => endpoint.selected)?.id ?? connectors.endpoint_id ?? null;
    state.connectConnectors = connectors.connectors ?? [];
    state.connectPlugins = plugins.plugins ?? [];
    state.connectWorker = worker;
    state.connectError = connectors.error_message || plugins.error_message || "";
		if (!state.connectError && connectors.truncated) state.connectError = "Connector snapshot is limited to 500 entries; refine the Connect deployment or API scope";
    state.connectState = state.connectError ? "error" : "ready";
    connectContextLoaded = true;
    state.selectedConnectorName = state.connectConnectors.some((connector) => connector.name === previousConnector) ? previousConnector : state.connectConnectors[0]?.name ?? null;
    configureServerTable(connectors.total ?? 0, connectors.next_page_token ?? "", ["name", "endpoint_name", "type", "state", "", ""], () => void refreshKafkaConnect(), undefined, "kafka-connect");
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.connectState = "error";
    state.connectError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.connectAbort === abort) state.connectAbort = null;
    renderResourceTable();
  }
}

export async function refreshKafkaConnectStatus(): Promise<void> {
  state.connectAbort?.abort();
  const abort = new AbortController();
  state.connectAbort = abort;
  const previousConnector = state.selectedConnectorName;
  try {
    const connectors = await loadKafkaConnectors({ ...serverTableRequest(), filter: state.filter }, abort.signal);
    if (abort.signal.aborted) return;
    state.connectConnectors = connectors.connectors ?? [];
    state.selectedConnectEndpointID = connectors.endpoint_id ?? state.selectedConnectEndpointID;
    state.connectError = connectors.error_message || "";
    if (!state.connectError && connectors.truncated) state.connectError = "Connector snapshot is limited to 500 entries; refine the Connect deployment or API scope";
    state.connectState = state.connectError ? "error" : "ready";
    state.selectedConnectorName = state.connectConnectors.some((connector) => connector.name === previousConnector) ? previousConnector : state.connectConnectors[0]?.name ?? null;
    configureServerTable(connectors.total ?? 0, connectors.next_page_token ?? "", ["name", "endpoint_name", "type", "state", "", ""], () => void refreshKafkaConnectStatus(), undefined, "kafka-connect");
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.connectState = "error";
    state.connectError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.connectAbort === abort) state.connectAbort = null;
    renderResourceTable();
  }
}

export function resetKafkaConnect(): void {
  state.connectAbort?.abort();
  state.connectAbort = null;
  state.connectConnectors = [];
  state.connectPlugins = [];
  state.connectEndpoints = [];
  state.selectedConnectEndpointID = null;
  state.connectWorker = null;
  state.selectedConnectorName = null;
  state.connectState = "idle";
  state.connectError = "";
  connectContextLoaded = false;
  resetKafkaConnectCatalog();
  connectView = "connectors";
  viewFilters.connectors = "";
  viewFilters.plugins = "";
}

export async function showKafkaConnectView(view: KafkaConnectView): Promise<void> {
  if (view === connectView) return;
  viewFilters[connectView] = state.filter;
  connectView = view;
  state.filter = viewFilters[view];
  elements.topicFilter.value = state.filter;
  elements.topicFilter.placeholder = view === "plugins" ? "Search installed plugins" : "Filter connectors";
  elements.topicFilter.setAttribute("aria-label", elements.topicFilter.placeholder);
  elements.detailsTitle.textContent = view === "plugins" ? "Plugin details" : "Connector details";
  clearServerTable("kafka-connect");
  resetCurrentTablePage();
  renderResourceTable();
  await refreshKafkaConnect();
}

export async function selectKafkaConnectEndpoint(id: string): Promise<void> {
  if (id === state.selectedConnectEndpointID) return;
  try {
    const endpoint = await selectPlatformEndpoint(id);
    state.selectedConnectEndpointID = endpoint.id;
    connectContextLoaded = false;
    setStatus(`Kafka Connect endpoint ${endpoint.name} selected for this session`);
    await refreshKafkaConnect();
  } catch (error) {
    setStatus(error instanceof Error ? error.message : String(error));
    renderResourceTable();
  }
}
