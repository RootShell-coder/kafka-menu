import {
  aclsChangedEvent, brokerConfigChangedEvent, certificatesChangedEvent, clusterFeaturesChangedEvent,
  clustersChangedEvent, consumerGroupsChangedEvent, groupAssignmentChangedEvent, kerberosMaterialsChangedEvent,
  quotasChangedEvent, reassignmentsChangedEvent, schemaRegistryChangedEvent, scramChangedEvent, screenChangedEvent, topicsChangedEvent,
} from "./events";
import type { ScreenKey } from "./state";
import { state } from "./state";
import { cancelScreenRequests } from "./request-lifecycle";
import { screenDataSignature } from "./screen-data-signature";
import { captureResourceSnapshot, invalidateResourceSnapshots, type SnapshotCommit } from "./session-resource-cache";
import { withoutVisualRefresh } from "./visual-refresh";

type Refresh = () => Promise<void>;

const mutationEvents = [brokerConfigChangedEvent, topicsChangedEvent, aclsChangedEvent, quotasChangedEvent,
  scramChangedEvent, reassignmentsChangedEvent, clusterFeaturesChangedEvent, consumerGroupsChangedEvent,
  schemaRegistryChangedEvent, groupAssignmentChangedEvent, clustersChangedEvent, certificatesChangedEvent, kerberosMaterialsChangedEvent];
const fastScreens = new Set<ScreenKey>(["messages", "consumer-groups", "reassignments", "operations", "kafka-connect"]);
const mediumScreens = new Set<ScreenKey>(["overview", "topics", "brokers", "features", "ksql", "schema-registry"]);
const governanceScreens = new Set<ScreenKey>(["acls", "quotas", "scram"]);

let refresh: Refresh | null = null;
let renderChanged: (() => void) | null = null;
let timer = 0;
let generation = 0;
let running: Promise<SnapshotCommit> | null = null;

export function bindSessionRefreshWatcher(activeRefresh: Refresh, activeRender: () => void): void {
  refresh = activeRefresh;
  renderChanged = activeRender;
  for (const event of mutationEvents) window.addEventListener(event, requestMutationRefresh);
  window.addEventListener(screenChangedEvent, () => { cancelScreenRequests(); schedule(0); });
  document.addEventListener("visibilitychange", () => schedule(document.hidden ? 60000 : 0));
  schedule(intervalFor(state.activeScreen));
}

export function requestMutationRefresh(): void {
  const token = ++generation;
  clearTimer();
  invalidateResourceSnapshots([activeResourceKey(state.activeScreen)]);
  // Kafka and durable PostgreSQL read models can converge just after the write
  // response. Refresh immediately, then verify the active page repeatedly.
  void refreshSequence(token, [0, 1000, 3000, 7000]);
}

export function requestScreenRefresh(): void { cancelScreenRequests(); schedule(0); }
export function rescheduleSessionRefresh(): void { schedule(intervalFor(state.activeScreen)); }

async function refreshSequence(token: number, delays: number[]): Promise<void> {
  let observedChange = false;
  for (const delay of delays) {
    if (token !== generation) return;
    if (delay) await wait(delay);
    if (token !== generation || document.hidden) continue;
    try {
      const result = await runRefresh();
      if (observedChange && !result.changed) break;
      observedChange ||= result.changed;
    } catch { /* a later convergence attempt still runs */ }
  }
  if (token === generation) schedule(intervalFor(state.activeScreen));
}

function schedule(delay: number): void {
  const token = ++generation;
  clearTimer();
  document.documentElement.dataset.sessionRefreshIntervalMs = String(document.hidden ? 60000 : intervalFor(state.activeScreen));
  timer = window.setTimeout(async () => {
    if (token !== generation) return;
    if (!document.hidden) try { await runRefresh(); } catch { /* next scheduled tick retries */ }
    if (token === generation) schedule(document.hidden ? 60000 : intervalFor(state.activeScreen));
  }, delay);
}

async function runRefresh(): Promise<SnapshotCommit> {
  const screen = state.activeScreen;
  const key = activeResourceKey(screen);
  const before = captureResourceSnapshot(key, screenDataSignature(screen));
  if (!refresh) return before;
  if (running) return running;
  document.documentElement.dataset.sessionRefreshLastStartedAt = new Date().toISOString();
  running = withoutVisualRefresh(refresh).then(async () => {
    const screenChanged = screen !== state.activeScreen;
    const result = captureResourceSnapshot(key, screenDataSignature(screen));
    if (screenChanged || result.changed) {
      await nextFrame();
      const started = performance.now();
      renderChanged?.();
      document.documentElement.dataset.sessionRefreshRenderMs = (performance.now() - started).toFixed(1);
    }
    // A screen-change refresh can arrive while the previous screen is still in
    // its silent watcher pass. Revalidate the new screen on the next task; do
    // not wait for its regular 5..60 second interval.
    if (screenChanged) window.setTimeout(requestScreenRefresh, 0);
    return result;
  }).finally(() => {
    document.documentElement.dataset.sessionRefreshLastFinishedAt = new Date().toISOString();
    running = null;
  });
  return running;
}

function activeResourceKey(screen: ScreenKey): string {
  const cluster = state.data?.active_cluster?.id ?? "no-cluster";
  const view = screen === "topics" ? state.topicWorkspaceView : screen === "brokers" ? state.brokerView : "list";
  return `${cluster}:${screen}:${view}`;
}

function intervalFor(screen: ScreenKey): number {
  if (screen === "topics" && state.topicWorkspaceView === "messages") return 5000;
  if (fastScreens.has(screen)) return 5000;
  if (mediumScreens.has(screen)) return 15000;
  if (governanceScreens.has(screen)) return 30000;
  return 60000;
}

function clearTimer(): void { if (timer) window.clearTimeout(timer); timer = 0; }
function wait(milliseconds: number): Promise<void> { return new Promise((resolve) => window.setTimeout(resolve, milliseconds)); }
function nextFrame(): Promise<void> { return new Promise((resolve) => window.requestAnimationFrame(() => resolve())); }
