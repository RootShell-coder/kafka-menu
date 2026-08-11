const latencySamples = new Map<string, number[]>();
let watcherDeltas = 0;
let droppedStreams = 0;
let requestErrors = 0;
let resourceErrors = 0;

export function recordRequestMetric(url: string, startedAt: number, ok: boolean): void {
  const resource = resourceCategory(url);
  const duration = Math.max(0, performance.now() - startedAt);
  const samples = latencySamples.get(resource) ?? [];
  samples.push(duration);
  if (samples.length > 64) samples.shift();
  latencySamples.set(resource, samples);
  if (!ok) requestErrors++;
  const sorted = [...samples].sort((left, right) => left - right);
  const p95 = sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * 0.95))] ?? 0;
  const root = document.documentElement.dataset;
  root.requestMetricResource = resource;
  root.requestLatencyLastMs = duration.toFixed(1);
  root.requestLatencyP95Ms = p95.toFixed(1);
  root.requestErrors = String(requestErrors);
}

export function recordWatcherDelta(): void {
  watcherDeltas++;
  document.documentElement.dataset.watcherDeltas = String(watcherDeltas);
}

export function recordDroppedStream(): void {
  droppedStreams++;
  document.documentElement.dataset.watcherDroppedStreams = String(droppedStreams);
}

export function recordResourceError(url: string): void {
  resourceErrors++;
  const root = document.documentElement.dataset;
  root.resourceErrors = String(resourceErrors);
  root.resourceErrorCategory = resourceCategory(url);
}

function resourceCategory(url: string): string {
  const path = new URL(url, window.location.origin).pathname;
  const prefix = "/api/v1/";
  if (!path.startsWith(prefix)) return "shell";
  const resource = path.slice(prefix.length).split("/", 1)[0];
  return resource && /^[a-z-]+$/.test(resource) ? resource : "other";
}
