import { loadACLs } from "../api/client";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { configureServerTable, serverTableRequest } from "./table-view";

export async function refreshACLs(): Promise<void> {
  resetACLs();
  const abort = new AbortController();
  state.aclsAbort = abort;
  state.aclsState = "loading";
  state.aclsError = "";
  renderResourceTable();

  try {
		const response = await loadACLs({ ...serverTableRequest(), filter: state.filter }, abort.signal);
    if (abort.signal.aborted) {
      return;
    }
    state.acls = response.acls ?? [];
    state.selectedACLKey = state.acls[0] ? aclKey(state.acls[0]) : null;
    state.aclsState = response.error_message ? "error" : "ready";
    state.aclsError = response.error_message ?? "";
		configureServerTable(response.total ?? 0, response.next_page_token ?? "", ["resource", "resource", "resource", "principal", "principal", "operation", "permission"], () => void refreshACLs(), undefined, "acls");
    renderResourceTable();
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") {
      return;
    }
    state.acls = [];
    state.selectedACLKey = null;
    state.aclsState = "error";
    state.aclsError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.aclsAbort === abort) {
      state.aclsAbort = null;
    }
  }
}

export function resetACLs(): void {
  if (state.aclsAbort) {
    state.aclsAbort.abort();
  }
  state.aclsAbort = null;
  state.acls = [];
  state.selectedACLKey = null;
  state.aclsState = "idle";
  state.aclsError = "";
}

export function aclKey(acl: {
  resource_type: string;
  resource_name: string;
  pattern_type: string;
  principal: string;
  host: string;
  operation: string;
  permission_type: string;
}): string {
  return [
    acl.resource_type,
    acl.resource_name,
    acl.pattern_type,
    acl.principal,
    acl.host,
    acl.operation,
    acl.permission_type,
  ].join("\u0000");
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }
  return String(error);
}
