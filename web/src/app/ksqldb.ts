import { loadKSQLInfo, loadKSQLObjects, loadKSQLPullQuery, loadKSQLQueryDetail, loadKSQLSourceDetail, loadPlatformEndpoints, selectPlatformEndpoint } from "../api/client";
import type { KSQLDetailResponse } from "../api/types";
import { renderResourceTable, setStatus } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

const queryPreviewLimit = 10;


export async function refreshKSQLDB(preserveEndpoint = false): Promise<void> {
	const endpoints = preserveEndpoint ? state.ksqlEndpoints : [];
	const selectedEndpointID = preserveEndpoint ? state.selectedKSQLEndpointID : null;
	resetKSQLDB();
	if (preserveEndpoint) {
		state.ksqlEndpoints = endpoints;
		state.selectedKSQLEndpointID = selectedEndpointID;
	}
  const abort = new AbortController();
  state.ksqlAbort = abort;
  state.ksqlState = "loading";
  state.ksqlError = "";
  configureServerTable(0, "", ["kind", "name", "topic", "", "", "status"], () => void refreshKSQLDB(), undefined, "ksql");
  renderResourceTable();

  try {
    const [endpoints, info, objects] = await Promise.all([
      loadPlatformEndpoints("ksqldb", abort.signal),
      loadKSQLInfo(abort.signal),
      loadKSQLObjects({ ...serverTableRequest(), filter: state.filter }, abort.signal),
    ]);
    if (abort.signal.aborted) {
      return;
    }
    state.ksqlInfo = info.info ?? null;
    state.ksqlEndpoints = endpoints.endpoints ?? [];
    state.selectedKSQLEndpointID = state.ksqlEndpoints.find((endpoint) => endpoint.selected)?.id ?? null;
    state.ksqlObjects = objects.objects ?? [];
    state.ksqlState = info.error_message || objects.error_message ? "error" : "ready";
    state.ksqlError = info.error_message || objects.error_message || "";
    configureServerTable(objects.total ?? 0, objects.next_page_token ?? "", ["kind", "name", "topic", "", "", "status"], () => void refreshKSQLDB(), undefined, "ksql");
    state.selectedKSQLObjectName = state.ksqlObjects[0]?.name ?? null;
    renderResourceTable();
    if (state.selectedKSQLObjectName && state.ksqlState !== "error") {
      void refreshKSQLObject(state.selectedKSQLObjectName);
    }
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.ksqlInfo = null;
    state.ksqlEndpoints = [];
    state.selectedKSQLEndpointID = null;
    state.ksqlObjects = [];
    state.selectedKSQLObjectName = null;
    state.ksqlState = "error";
    state.ksqlError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.ksqlAbort === abort) {
      state.ksqlAbort = null;
    }
  }
}

export async function refreshKSQLObject(name: string): Promise<void> {
  abortKSQLDetail();
  const object = state.ksqlObjects.find((item) => item.name === name) ?? null;
  const abort = new AbortController();
  state.ksqlDetailAbort = abort;
  state.selectedKSQLObjectName = name;
  state.selectedKSQLDetail = null;
  state.selectedKSQLQuery = null;
  state.ksqlDetailState = "loading";
  state.ksqlDetailError = "";
  renderResourceTable();

  try {
    const detail = await loadKSQLDetail(name, object?.kind ?? "", abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.selectedKSQLDetail = detail.detail ?? null;
    state.ksqlDetailError = detail.error_message ?? "";

    if (!detail.error_message && isPullQueryTarget(object?.kind ?? "")) {
      const query = await loadKSQLPullQuery(name, queryPreviewLimit, abort.signal);
      if (abort.signal.aborted) {
        return;
      }
      state.selectedKSQLQuery = query.result ?? null;
      state.ksqlDetailError = query.error_message ?? "";
    }

    state.ksqlDetailState = state.ksqlDetailError ? "error" : "ready";
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.selectedKSQLDetail = null;
    state.selectedKSQLQuery = null;
    state.ksqlDetailState = "error";
    state.ksqlDetailError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.ksqlDetailAbort === abort) {
      state.ksqlDetailAbort = null;
    }
  }
}

export function resetKSQLDB(): void {
  if (state.ksqlAbort) {
    state.ksqlAbort.abort();
  }
  abortKSQLDetail();
  state.ksqlAbort = null;
  state.ksqlInfo = null;
  state.ksqlEndpoints = [];
  state.selectedKSQLEndpointID = null;
  state.ksqlObjects = [];
  state.selectedKSQLObjectName = null;
  state.selectedKSQLDetail = null;
  state.selectedKSQLQuery = null;
  state.ksqlState = "idle";
  state.ksqlDetailState = "idle";
  state.ksqlError = "";
  state.ksqlDetailError = "";
}

export async function selectKSQLDBEndpoint(id: string): Promise<void> {
  if (id === state.selectedKSQLEndpointID) return;
  try {
    const endpoint = await selectPlatformEndpoint(id);
    state.selectedKSQLEndpointID = endpoint.id;
    setStatus(`ksqlDB endpoint ${endpoint.name} selected for this session`);
		await refreshKSQLDB(true);
  } catch (error) {
    setStatus(errorMessage(error));
    renderResourceTable();
  }
}

function loadKSQLDetail(name: string, kind: string, signal: AbortSignal): Promise<KSQLDetailResponse> {
  if (kind.toUpperCase() === "QUERY") {
    return loadKSQLQueryDetail(name, signal);
  }
  if (kind.toUpperCase() === "TOPIC") {
    const object = state.ksqlObjects.find((item) => item.name === name);
    return Promise.resolve({ server_time: new Date().toISOString(), detail: { title: name, rows: [
      { name: "Type", value: "Kafka topic" },
      { name: "Partitions", value: object?.partitions || "-" },
      { name: "Replicas", value: object?.replicas || "-" },
    ] } });
  }
  return loadKSQLSourceDetail(name, signal);
}

function isPullQueryTarget(kind: string): boolean {
  const normalized = kind.toUpperCase();
  return normalized === "STREAM" || normalized === "TABLE";
}

function abortKSQLDetail(): void {
  if (state.ksqlDetailAbort) {
    state.ksqlDetailAbort.abort();
  }
  state.ksqlDetailAbort = null;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
