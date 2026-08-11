import type { ScreenKey } from "./state";

const screens = new Set<ScreenKey>([
  "overview", "brokers", "topics", "consumer-groups", "messages", "audit",
  "schema-registry", "ksql", "acls", "quotas", "scram", "reassignments", "features",
  "operations", "clusters", "certificates", "users", "settings", "kafka-connect",
]);

export function screenRoute(screen: ScreenKey): string {
  return `#/${screen}`;
}

export function screenFromLocation(): ScreenKey | null {
  const value = window.location.hash.replace(/^#\/?/, "");
  return screens.has(value as ScreenKey) ? value as ScreenKey : null;
}

export function navigateToScreen(screen: ScreenKey): void {
  window.history.pushState({}, "", screenRoute(screen));
}
