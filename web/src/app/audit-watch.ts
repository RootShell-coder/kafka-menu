import type { AuditEventRow, AuditTailResponse } from "../api/types";
import { watchAudit } from "../api/watch";
import { renderResourceTable, renderWatcherStatus, setStatus } from "./render";
import { state } from "./state";
import { refreshAudit } from "./audit";

export function startAuditWatch(): void {
  stopAuditWatch();
  state.auditState = "loading";
  state.auditError = "";
  state.auditWatch.state = "connecting";
  state.auditWatch.errorMessage = "";
  renderResourceTable();
  renderWatcherStatus();

  state.auditWatch.connection = watchAudit(applyAuditTail, (message) => {
    state.auditWatch.state = state.auditWatch.lastUpdate ? "stale" : "error";
    state.auditWatch.errorMessage = message;
    state.auditState = state.auditEvents.length > 0 ? "ready" : "error";
    state.auditError = message;
    setStatus(message);
    renderResourceTable();
    renderWatcherStatus();
  });
}

export function stopAuditWatch(): void {
  if (state.auditWatch.connection) {
    state.auditWatch.connection.close();
  }
  state.auditWatch.connection = null;
  state.auditWatch.state = "idle";
  state.auditWatch.errorMessage = "";
}

function applyAuditTail(tail: AuditTailResponse): void {
  if (state.data) {
    state.data.server_time = tail.server_time ?? state.data.server_time;
  }
  state.auditWatch.state = tail.error_message ? "stale" : "live";
  state.auditWatch.lastUpdate = new Date();
  state.auditWatch.errorMessage = tail.error_message ?? "";
  if (state.activeScreen === "audit") {
    const currentHead = state.auditEvents[0]?.id ?? 0;
    const nextHead = tail.events?.[0]?.id ?? 0;
    if (tail.error_message || currentHead !== nextHead) void refreshAudit();
    renderWatcherStatus();
    return;
  }
  state.auditEvents = tail.events ?? [];
  const selectedStillVisible = state.auditEvents.some((event) => auditEventKey(event) === state.selectedAuditEventKey);
  if (!selectedStillVisible) {
    state.selectedAuditEventKey = state.auditEvents[0] ? auditEventKey(state.auditEvents[0]) : null;
  }
  state.auditState = tail.error_message ? "error" : "ready";
  state.auditError = tail.error_message ?? "";
  renderResourceTable();
  renderWatcherStatus();
}

function auditEventKey(event: AuditEventRow): string {
  return event.id ? String(event.id) : `${event.request_id || event.time}\u0000${event.operation}\u0000${event.target}`;
}
