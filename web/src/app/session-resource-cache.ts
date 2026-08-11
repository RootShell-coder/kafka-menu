export interface ResourceSnapshot {
  readonly key: string;
  readonly version: number;
  readonly etag: string;
  readonly signature: string;
  readonly capturedAt: string;
}

export interface SnapshotCommit extends ResourceSnapshot {
  readonly changed: boolean;
}

const snapshots = new Map<string, ResourceSnapshot>();
let hits = 0;
let misses = 0;
let deltas = 0;

export function captureResourceSnapshot(key: string, signature: string): SnapshotCommit {
  const previous = snapshots.get(key);
  if (previous?.signature === signature) {
    hits++;
    publishMetrics(previous, false);
    return Object.freeze({ ...previous, changed: false });
  }
  misses++;
  if (previous) deltas++;
  const snapshot = Object.freeze({
    key,
    version: (previous?.version ?? 0) + 1,
    etag: `W/\"${hashSignature(signature)}\"`,
    signature,
    capturedAt: new Date().toISOString(),
  });
  snapshots.set(key, snapshot);
  publishMetrics(snapshot, Boolean(previous));
  return Object.freeze({ ...snapshot, changed: true });
}

export function invalidateResourceSnapshots(keys: readonly string[]): void {
  for (const key of keys) snapshots.delete(key);
  document.documentElement.dataset.sessionCacheInvalidated = keys.join(",");
}

export function resetResourceSnapshots(): void {
  snapshots.clear();
  hits = 0;
  misses = 0;
  deltas = 0;
  publishMetrics(null, false);
}

function publishMetrics(snapshot: ResourceSnapshot | null, changed: boolean): void {
  const root = document.documentElement.dataset;
  root.sessionCacheHits = String(hits);
  root.sessionCacheMisses = String(misses);
  root.sessionCacheDeltas = String(deltas);
  root.sessionCacheChanged = String(changed);
  root.sessionCacheKey = snapshot?.key ?? "";
  root.sessionCacheVersion = snapshot ? String(snapshot.version) : "0";
  root.sessionCacheEtag = snapshot?.etag ?? "";
}

function hashSignature(value: string): string {
  let hash = 0x811c9dc5;
  for (let index = 0; index < value.length; index++) {
    hash ^= value.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, "0");
}
