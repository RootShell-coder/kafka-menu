import { elements } from "./dom";

const detailsCollapsedStorageKey = "kafkamenu.layout.details-collapsed";

export function openNavigation(): void {
  elements.appShell.classList.add("navigation-open");
  elements.menuToggle.setAttribute("aria-expanded", "true");
  elements.sidebar.setAttribute("aria-hidden", "false");
}

export function openDetails(): void {
  elements.appShell.classList.remove("navigation-open");
  setDetailsCollapsed(false);
}

export function closeShellPanels(): void {
  elements.appShell.classList.remove("navigation-open");
  elements.menuToggle.setAttribute("aria-expanded", "false");
  if (matchMedia("(max-width: 900px)").matches) elements.sidebar.setAttribute("aria-hidden", "true");
}

export function bindShellControls(): void {
  restoreDetailsPreference();
  elements.menuToggle.addEventListener("click", openNavigation);
  elements.sidebarClose.addEventListener("click", closeShellPanels);
  elements.detailsToggle.addEventListener("click", () => setDetailsCollapsed(!elements.appShell.classList.contains("details-collapsed")));
  elements.detailsClose.addEventListener("click", () => setDetailsCollapsed(true));
  elements.shellBackdrop.addEventListener("click", closeShellPanels);
  window.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      closeShellPanels();
    }
  });
  matchMedia("(max-width: 900px)").addEventListener("change", (event) => {
    if (!event.matches) elements.appShell.classList.remove("navigation-open");
    elements.sidebar.setAttribute("aria-hidden", String(event.matches && !elements.appShell.classList.contains("navigation-open")));
    elements.menuToggle.setAttribute("aria-expanded", String(event.matches && elements.appShell.classList.contains("navigation-open")));
  });
}

function restoreDetailsPreference(): void {
  let collapsed = false;
  try { collapsed = localStorage.getItem(detailsCollapsedStorageKey) === "true"; } catch { /* storage may be disabled */ }
  elements.appShell.classList.toggle("details-collapsed", collapsed);
  updateDetailsToggle();
  elements.menuToggle.setAttribute("aria-expanded", "false");
  elements.sidebar.setAttribute("aria-hidden", String(matchMedia("(max-width: 900px)").matches));
}

function setDetailsCollapsed(collapsed: boolean): void {
  elements.appShell.classList.toggle("details-collapsed", collapsed);
  try { localStorage.setItem(detailsCollapsedStorageKey, String(collapsed)); } catch { /* storage may be disabled */ }
  updateDetailsToggle();
}

function updateDetailsToggle(): void {
  const collapsed = elements.appShell.classList.contains("details-collapsed");
  elements.detailsToggle.textContent = collapsed ? "Show details" : "Hide details";
  elements.detailsToggle.setAttribute("aria-expanded", String(!collapsed));
  elements.detailsPane.setAttribute("aria-hidden", String(collapsed));
}
