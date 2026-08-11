import { simulateIdentityPrincipalAccess, type AccessSimulationResponse } from "../api/users";
import type { IdentityPrincipalRow } from "../api/types";
import { state } from "./state";

export function renderAccessSimulator(container: HTMLElement, principal: IdentityPrincipalRow): void {
  const fieldset = document.createElement("fieldset");
  fieldset.className = "access-simulator";
  const legend = document.createElement("legend");
  legend.textContent = "Effective access simulator";
  const cluster = document.createElement("select");
  cluster.setAttribute("aria-label", "Simulation cluster");
  const availableClusters = state.clusters.length > 0 ? state.clusters : state.data ? [state.data.active_cluster] : [];
  for (const item of availableClusters) cluster.append(option(item.id, item.name || item.id));
  const capability = document.createElement("select");
  capability.setAttribute("aria-label", "Simulation action");
  for (const item of state.accessCapabilities) {
    capability.append(option(item.name, `${item.category} / ${item.resource_label} / ${item.action_label}`));
  }
  const resource = document.createElement("input");
  resource.placeholder = "Resource name, for example orders.created";
  resource.autocomplete = "off";
  const evaluate = document.createElement("button");
  evaluate.type = "button";
  evaluate.className = "action-button";
  evaluate.textContent = "Evaluate access";
  evaluate.disabled = availableClusters.length === 0;
  const result = document.createElement("div");
  result.className = "access-simulator-result";
  evaluate.addEventListener("click", async () => {
    evaluate.disabled = true;
    result.textContent = "Evaluating…";
    try {
      const response = await simulateIdentityPrincipalAccess({
        principal_source: principal.source,
        principal_id: principal.id,
        cluster_id: cluster.value,
        resource_name: resource.value.trim(),
        capability: capability.value,
      });
      renderSimulationResult(result, response);
    } catch (error) {
      result.textContent = error instanceof Error ? error.message : String(error);
    } finally {
      evaluate.disabled = false;
    }
  });
  fieldset.append(legend, labelled("Cluster", cluster), labelled("Resource / action", capability), labelled("Resource name", resource), evaluate, result);
  container.append(fieldset);
}

function renderSimulationResult(container: HTMLElement, response: AccessSimulationResponse): void {
  container.replaceChildren();
  const decision = document.createElement("strong");
  decision.className = response.allowed ? "simulation-allowed" : "simulation-denied";
  decision.textContent = response.allowed ? "Allowed" : `Denied: ${response.reason}`;
  const sourceList = document.createElement("ul");
  for (const trace of response.traces) {
    const item = document.createElement("li");
    const clusters = trace.cluster_patterns?.join(", ") || "all clusters";
    const resources = trace.resource_patterns?.join(", ") || "all resources";
    item.textContent = `${trace.role_set_id} → ${trace.role_id}: ${trace.matched ? "match" : trace.reason}; clusters ${clusters}; resources ${resources}`;
    sourceList.append(item);
  }
  if (!response.traces.length) {
    const item = document.createElement("li"); item.textContent = "No Role Set grants this action"; sourceList.append(item);
  }
  container.append(decision, sourceList);
}

function labelled(text: string, control: HTMLElement): HTMLLabelElement {
  const label = document.createElement("label");
  const title = document.createElement("span"); title.textContent = text;
  label.append(title, control);
  return label;
}

function option(value: string, label: string): HTMLOptionElement {
  const item = document.createElement("option"); item.value = value; item.textContent = label; return item;
}
