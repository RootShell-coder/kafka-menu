import type { BootstrapResponse, OverviewResponse } from "./types";
import { loadJSON } from "./request";

export function loadBootstrap(signal?: AbortSignal): Promise<BootstrapResponse> {
  return loadJSON("/api/v1/bootstrap", signal);
}

export function loadOverview(signal?: AbortSignal): Promise<OverviewResponse> {
  return loadJSON("/api/v1/overview", signal);
}
