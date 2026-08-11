import { elements } from "./dom";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderClusterFeatureLevels(renderHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.clusterFeatureLevels.filter((item) => !state.filter || item.name.toLowerCase().includes(state.filter));
  elements.topicCount.textContent = formatRowCount(rows.length); elements.topicsBody.replaceChildren(); renderHeader(["Feature", "Supported", "Finalized", "Brokers"]);
  if (state.clusterFeatureLevelsState === "loading") return empty("Loading cluster features", appendDetail);
  if (state.clusterFeatureLevelsState === "error") return empty(state.clusterFeatureLevelsError, appendDetail);
  if (rows.length === 0) return empty("No feature levels reported by Kafka", appendDetail);
  if (!rows.some((item) => item.name === state.selectedClusterFeatureName)) state.selectedClusterFeatureName = rows[0]?.name ?? null;
  for (const item of rows) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${escapeHTML(item.name)}</td><td>${item.supported_min}..${item.supported_max}</td><td>${item.finalized ? statusBadge(`${item.finalized_min}..${item.finalized_max}`, "success") : statusBadge("Not finalized", "neutral")}</td><td>${item.broker_count}</td>`;
    bindSelectableRow(row, item.name === state.selectedClusterFeatureName, () => { state.selectedClusterFeatureName = item.name; renderResourceTable(); }); elements.topicsBody.append(row);
  }
  elements.detailsList.replaceChildren(); const selected = rows.find((item) => item.name === state.selectedClusterFeatureName);
  if (!selected) return;
  appendDetail("Feature", selected.name); appendDetail("Finalized epoch", String(state.clusterFeatureEpoch)); appendDetail("Supported by every broker", `${selected.supported_min}..${selected.supported_max}`); appendDetail("Finalized", selected.finalized ? `${selected.finalized_min}..${selected.finalized_max}` : "No finalized level"); appendDetail("Brokers", String(selected.broker_count));
}

function empty(message: string, appendDetail: (label: string, value: string) => void): void { const row = document.createElement("tr"); row.innerHTML = `<td colspan="4" class="empty-cell">${escapeHTML(message)}</td>`; elements.topicsBody.append(row); elements.detailsList.replaceChildren(); appendDetail("State", message); }
