import { state } from "./state";

export function resetAudit(): void {
  state.auditAbort?.abort();
  state.auditAbort = null;
  state.auditEvents = [];
  state.selectedAuditEventKey = null;
  state.auditState = "idle";
  state.auditError = "";
  state.auditWatch.lastUpdate = null;
  state.auditWatch.errorMessage = "";
}
