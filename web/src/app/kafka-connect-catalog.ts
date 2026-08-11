import { loadKafkaConnectCatalog, loadKafkaConnectCatalogPlugin, loadPlatformEndpoints } from "../api/client";
import type { KafkaConnectCatalogDetailResponse, KafkaConnectManagedPlugin } from "../api/kafka-connect-types";
import { renderResourceDetails, renderResourceTable } from "./render";
import { state, type ResourceState } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

interface CatalogState {
  plugins: KafkaConnectManagedPlugin[];
  selectedID: string | null;
  detail: KafkaConnectCatalogDetailResponse | null;
  state: ResourceState;
  detailState: ResourceState;
  error: string;
  detailError: string;
  abort: AbortController | null;
  detailAbort: AbortController | null;
}

const catalog: CatalogState = {
  plugins: [], selectedID: null, detail: null,
  state: "idle", detailState: "idle", error: "", detailError: "", abort: null, detailAbort: null,
};

export function kafkaConnectCatalogState(): Readonly<CatalogState> {
  return catalog;
}

export async function refreshKafkaConnectCatalog(): Promise<void> {
  const previousID = catalog.selectedID;
  catalog.abort?.abort();
  const abort = new AbortController();
  catalog.abort = abort;
  catalog.state = "loading";
  catalog.error = "";
  renderResourceTable();
  try {
    const request = serverTableRequest();
    const [endpointResponse, response] = await Promise.all([
      loadPlatformEndpoints("kafka_connect", abort.signal),
      loadKafkaConnectCatalog({ ...request, filter: state.filter }, abort.signal),
    ]);
    if (abort.signal.aborted) return;
    state.connectEndpoints = endpointResponse.endpoints ?? [];
    state.selectedConnectEndpointID = state.connectEndpoints.find((endpoint) => endpoint.selected)?.id ?? null;
    catalog.plugins = response.plugins ?? [];
    catalog.error = response.error_message || "";
    catalog.state = catalog.error ? "error" : "ready";
    catalog.selectedID = catalog.plugins.some((plugin) => pluginID(plugin) === previousID) ? previousID : catalog.plugins[0] ? pluginID(catalog.plugins[0]) : null;
    configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["title", "owner", "version"], () => void refreshKafkaConnectCatalog(), undefined, "kafka-connect");
    if (catalog.selectedID) await loadSelectedCatalogPlugin(catalog.selectedID, false);
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    catalog.state = "error";
    catalog.error = error instanceof Error ? error.message : String(error);
  } finally {
    if (catalog.abort === abort) catalog.abort = null;
    renderResourceTable();
  }
}

export async function selectKafkaConnectCatalogPlugin(plugin: KafkaConnectManagedPlugin): Promise<void> {
  const id = pluginID(plugin);
  if (catalog.selectedID === id && catalog.detail?.plugin && pluginID(catalog.detail.plugin) === id) return;
  catalog.selectedID = id;
  renderResourceDetails();
  await loadSelectedCatalogPlugin(id, true);
}

export function resetKafkaConnectCatalog(): void {
  catalog.abort?.abort();
  catalog.detailAbort?.abort();
  Object.assign(catalog, {
    plugins: [], selectedID: null, detail: null,
    state: "idle", detailState: "idle", error: "", detailError: "", abort: null, detailAbort: null,
  });
}

async function loadSelectedCatalogPlugin(id: string, renderLoading: boolean): Promise<void> {
  const [owner, name] = id.split("/", 2);
  if (!owner || !name) return;
  catalog.detailAbort?.abort();
  const abort = new AbortController();
  catalog.detailAbort = abort;
  catalog.detailState = "loading";
  catalog.detailError = "";
  if (renderLoading) renderResourceDetails();
  try {
    const detail = await loadKafkaConnectCatalogPlugin(owner, name, abort.signal);
    if (abort.signal.aborted || catalog.selectedID !== id) return;
    catalog.detail = detail;
    catalog.detailState = detail.error_message ? "error" : "ready";
    catalog.detailError = detail.error_message || "";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    if (catalog.selectedID !== id) return;
    catalog.detail = null;
    catalog.detailState = "error";
    catalog.detailError = error instanceof Error ? error.message : String(error);
  } finally {
    if (catalog.detailAbort === abort) catalog.detailAbort = null;
    if (renderLoading) renderResourceDetails();
  }
}

function pluginID(plugin: KafkaConnectManagedPlugin): string {
  return `${plugin.owner}/${plugin.name}`;
}
