import { loadSCRAM } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshSCRAM(): Promise<void> {
  resetSCRAM();
	const feature = state.clusterFeatures.find((item) => item.name === "scram.alter");
	if (feature && !feature.supported) {
		state.scramState = "error";
		state.scramError = feature.reason || "Dynamic SCRAM credential management is not supported by this Kafka cluster";
		renderResourceTable();
		return;
	}
  const abort = new AbortController();
  state.scramAbort = abort;
  state.scramState = "loading";
  state.scramError = "";
  renderResourceTable();

  try {
		const response = await loadSCRAM({ ...serverTableRequest(), filter: state.filter }, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.scramCredentials = response.credentials ?? [];
    state.selectedSCRAMKey = state.scramCredentials[0] ? scramKey(state.scramCredentials[0]) : null;
    state.scramState = response.error_message ? "error" : "ready";
    state.scramError = response.error_message ?? "";
		configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["user", "mechanism", "iterations", "user"], () => void refreshSCRAM(), undefined, "scram");
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.scramCredentials = [];
    state.selectedSCRAMKey = null;
    state.scramState = "error";
    state.scramError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.scramAbort === abort) {
      state.scramAbort = null;
    }
  }
}

export function resetSCRAM(): void {
  if (state.scramAbort) {
    state.scramAbort.abort();
  }
  state.scramAbort = null;
  state.scramCredentials = [];
  state.selectedSCRAMKey = null;
  state.scramState = "idle";
  state.scramError = "";
}

export function scramKey(credential: { user: string; mechanism: string }): string {
  return `${credential.user}\u0000${credential.mechanism}`;
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
