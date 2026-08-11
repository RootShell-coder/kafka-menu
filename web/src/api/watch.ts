import type { AuditTailResponse, MetadataSnapshotResponse, OperationProgressResponse } from "./types";
import { recordDroppedStream, recordWatcherDelta } from "../app/client-observability";

export type MetadataSnapshotHandler = (snapshot: MetadataSnapshotResponse) => void;
export type AuditTailHandler = (tail: AuditTailResponse) => void;
export type WatchErrorHandler = (message: string) => void;
export type WatchInvalidationHandler = (invalidation: SessionContextInvalidation) => void;
export type OperationProgressHandler = (progress: OperationProgressResponse) => void;

export interface SessionContextInvalidation {
  server_time: string;
  reason: "selection_changed" | "cluster_unavailable" | "cluster_access_revoked" | "session_expired" | "session_ended";
}

export interface MetadataWatcher {
  close(): void;
}

export interface AuditWatcher {
  close(): void;
}

export interface OperationWatcher {
  close(): void;
}

export function watchMetadata(onSnapshot: MetadataSnapshotHandler, onError: WatchErrorHandler, onInvalidated: WatchInvalidationHandler): MetadataWatcher {
  if (!("EventSource" in window)) {
    onError("metadata watch is not supported by this browser");
    return { close() {} };
  }

  const source = new EventSource("/api/v1/watch/metadata");
  let invalidated = false;
  source.addEventListener("metadata_snapshot", (event) => {
    try {
      recordWatcherDelta();
      onSnapshot(JSON.parse(event.data) as MetadataSnapshotResponse);
    } catch (error) {
      onError(error instanceof Error ? error.message : String(error));
    }
  });
  source.addEventListener("session_context_invalidated", (event) => {
    invalidated = true;
    source.close();
    try {
      onInvalidated(JSON.parse(event.data) as SessionContextInvalidation);
    } catch (error) {
      onError(error instanceof Error ? error.message : String(error));
    }
  });
  source.onerror = () => {
    if (!invalidated) { recordDroppedStream(); onError("metadata watch connection lost"); }
  };

  return {
    close() {
      source.close();
    },
  };
}

export function watchAudit(onTail: AuditTailHandler, onError: WatchErrorHandler): AuditWatcher {
  if (!("EventSource" in window)) {
    onError("audit watch is not supported by this browser");
    return { close() {} };
  }

  const source = new EventSource("/api/v1/watch/audit?limit=200");
  let invalidated = false;
  source.addEventListener("audit_tail", (event) => {
    try {
      recordWatcherDelta();
      onTail(JSON.parse(event.data) as AuditTailResponse);
    } catch (error) {
      onError(error instanceof Error ? error.message : String(error));
    }
  });
  source.addEventListener("session_context_invalidated", () => {
    invalidated = true;
    source.close();
  });
  source.onerror = () => {
    if (!invalidated) { recordDroppedStream(); onError("audit watch connection lost"); }
  };

  return {
    close() {
      source.close();
    },
  };
}

export function watchOperations(onProgress: OperationProgressHandler, onError: WatchErrorHandler, onInvalidated: WatchInvalidationHandler): OperationWatcher {
  if (!("EventSource" in window)) {
    onError("operation watch is not supported by this browser");
    return { close() {} };
  }
  const source = new EventSource("/api/v1/watch/operations");
  let invalidated = false;
  source.addEventListener("operation_progress", (event) => {
    try { recordWatcherDelta(); onProgress(JSON.parse(event.data) as OperationProgressResponse); }
    catch (error) { onError(error instanceof Error ? error.message : String(error)); }
  });
  source.addEventListener("session_context_invalidated", (event) => {
    invalidated = true;
    source.close();
    try { onInvalidated(JSON.parse(event.data) as SessionContextInvalidation); }
    catch (error) { onError(error instanceof Error ? error.message : String(error)); }
  });
  source.onerror = () => { if (!invalidated) { recordDroppedStream(); onError("operation watch connection lost"); } };
  return { close() { source.close(); } };
}
