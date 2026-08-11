import type { NavigationItem } from "../api/types";
import { canAccessScreen } from "./access";
import { elements } from "./dom";
import { screenRoute } from "./routing";
import { type ScreenKey, state } from "./state";

type NavigationSelection = (screen: ScreenKey | null, label: string) => void;

let renderedSignature = "";
let selectionHandler: NavigationSelection = () => undefined;
let clickBound = false;

export function renderNavigation(items: NavigationItem[], onSelect: NavigationSelection): void {
  selectionHandler = onSelect;
  bindNavigationClick();
  const visible = items.filter((item) => {
    const screen = screenFromNavigationKey(item.key);
    return !screen || canAccessScreen(screen);
  });
  const signature = visible.map((item) => `${item.group}\u0000${item.key}\u0000${item.label}`).join("\u0001");
  if (signature !== renderedSignature) {
    rebuildNavigation(visible);
    renderedSignature = signature;
  }
  updateActiveNavigation();
}

export function clearNavigation(): void {
  elements.navigation.replaceChildren();
  renderedSignature = "";
}

export function screenFromNavigationKey(key: string): ScreenKey | null {
  const screen = key === "ksql" ? "ksql" : key === "certificates" ? "certificates" : key;
  const supported: ScreenKey[] = [
    "overview", "brokers", "topics", "consumer-groups", "messages", "audit",
    "schema-registry", "ksql", "kafka-connect", "acls", "quotas", "scram",
    "reassignments", "features", "operations", "clusters", "certificates", "users", "settings",
  ];
  return supported.includes(screen as ScreenKey) ? screen as ScreenKey : null;
}

function rebuildNavigation(items: NavigationItem[]): void {
  const fragment = document.createDocumentFragment();
  let currentGroup = "";
  for (const item of items) {
    if (item.group !== currentGroup) {
      const heading = document.createElement("div");
      heading.className = "navigation-group";
      heading.textContent = item.group;
      fragment.append(heading);
      currentGroup = item.group;
    }
    const screen = screenFromNavigationKey(item.key);
    const button = document.createElement("a");
    button.href = screen ? screenRoute(screen) : "#";
    button.className = "nav-button";
    button.dataset.screen = screen ?? "";
    button.textContent = item.label;
    fragment.append(button);
  }
  elements.navigation.replaceChildren(fragment);
}

function bindNavigationClick(): void {
  if (clickBound) return;
  clickBound = true;
  elements.navigation.addEventListener("click", (event) => {
    const target = event.target instanceof Element ? event.target.closest<HTMLAnchorElement>(".nav-button") : null;
    if (!target || !elements.navigation.contains(target)) return;
    event.preventDefault();
    selectionHandler(screenFromNavigationKey(target.dataset.screen ?? ""), target.textContent?.trim() ?? "");
  });
}

function updateActiveNavigation(): void {
  for (const button of elements.navigation.querySelectorAll<HTMLAnchorElement>(".nav-button")) {
    const screen = screenFromNavigationKey(button.dataset.screen ?? "");
    const active = screen === state.activeScreen || (screen === "topics" && state.activeScreen === "messages");
    button.classList.toggle("active", active);
  }
}
