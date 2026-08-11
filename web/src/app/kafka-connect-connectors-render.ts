import { elements } from "./dom";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderKafkaConnectors(renderHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.connectConnectors;
  elements.topicCount.textContent = formatRowCount(rows.length);
  renderHeader(["Name", "Endpoint", "Type", "State", "Worker", "Tasks"]);
  if (state.connectState === "loading") return empty("Loading Kafka Connect connectors", appendDetail);
  if (state.connectState === "error") return empty(state.connectError, appendDetail);
  if (!rows.length) return empty("No connectors", appendDetail);
  if (!rows.some((row) => row.name === state.selectedConnectorName)) state.selectedConnectorName = rows[0]?.name ?? null;
  reconcileRows(rows, renderHeader, appendDetail);
  const selected = rows.find((row) => row.name === state.selectedConnectorName) ?? null;
  elements.detailsList.replaceChildren();
  if (!selected) return;
  appendDetail("Name", selected.name);
  appendDetail("Endpoint", selected.endpoint_name || state.connectWorker?.endpoint_name || "-");
  appendDetail("State", selected.state || "-");
  appendDetail("Lifecycle", selected.lifecycle);
  appendDetail("Failed tasks", String(selected.failed_task_count));
  appendDetail("Worker", selected.worker || "-");
  appendTaskDetails(selected.tasks ?? []);
  appendDetail("Installed plugins", String(state.connectPlugins.length));
  appendDetail("Worker version", state.connectWorker?.info?.version || "Unavailable");
  appendDetail("Kafka cluster ID", state.connectWorker?.info?.kafka_cluster_id || "-");
  appendDetail("Connector offsets API", state.connectWorker?.capabilities?.connector_offsets || "unknown");
  appendDetail("Connector topics API", state.connectWorker?.capabilities?.connector_topics || "unknown");
  appendDetail("Stop API", state.connectWorker?.capabilities?.stop_connector || "unknown");
}

function reconcileRows(rows: typeof state.connectConnectors, renderHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const existing = new Map(Array.from(elements.topicsBody.querySelectorAll<HTMLTableRowElement>("tr[data-connector-name]"))
    .map((row) => [row.dataset.connectorName ?? "", row]));
  for (const connector of rows) {
    let row = existing.get(connector.name);
    if (!row) {
      row = document.createElement("tr");
      row.dataset.connectorName = connector.name;
      bindSelectableRow(row, false, () => { state.selectedConnectorName = connector.name; renderKafkaConnectors(renderHeader, appendDetail); });
    }
    existing.delete(connector.name);
    row.classList.toggle("selected", connector.name === state.selectedConnectorName);
    const snapshot = JSON.stringify([connector.endpoint_name, connector.type, connector.lifecycle, connector.worker, connector.tasks?.length, connector.failed_task_count]);
    if (row.dataset.snapshot !== snapshot) {
      const tasks = connector.failed_task_count > 0 ? `${connector.tasks?.length ?? 0} (${connector.failed_task_count} failed)` : String(connector.tasks?.length ?? 0);
      row.innerHTML = `<td>${escapeHTML(connector.name)}</td><td>${escapeHTML(connector.endpoint_name || "-")}</td><td>${escapeHTML(connector.type || "-")}</td><td>${lifecycleBadge(connector.lifecycle)}</td><td>${escapeHTML(connector.worker || "-")}</td><td>${escapeHTML(tasks)}</td>`;
      row.dataset.snapshot = snapshot;
    }
    elements.topicsBody.append(row);
  }
  for (const row of existing.values()) row.remove();
  for (const row of elements.topicsBody.querySelectorAll("tr:not([data-connector-name])")) row.remove();
}

function lifecycleBadge(lifecycle: string): string {
  if (lifecycle === "healthy") return statusBadge("Healthy", "success");
  if (["degraded", "transitioning", "paused"].includes(lifecycle)) return statusBadge(lifecycle, "warning");
  if (["failed", "unavailable"].includes(lifecycle)) return statusBadge(lifecycle, "danger");
  return statusBadge(lifecycle || "unknown", "neutral");
}

function appendTaskDetails(tasks: Array<{ id: number; state: string; worker: string; log_url?: string; failed: boolean }>): void {
  const term = document.createElement("dt");
  term.textContent = "Tasks";
  const description = document.createElement("dd");
  if (!tasks.length) {
    description.textContent = "None";
  } else {
    const list = document.createElement("ul");
    list.className = "connect-task-list";
    for (const task of tasks) {
      const item = document.createElement("li");
      const text = `Task ${task.id}: ${task.state} @ ${task.worker}${task.failed ? " — failed; open logs for diagnostics" : ""}`;
      if (task.log_url) {
        const link = document.createElement("a");
        link.href = task.log_url;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.textContent = text;
        link.title = "Open task logs";
        item.append(link);
      } else {
        item.textContent = text;
      }
      list.append(item);
    }
    description.append(list);
  }
  elements.detailsList.append(term, description);
}

function empty(message: string, appendDetail: (label: string, value: string) => void): void {
  elements.topicsBody.replaceChildren();
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  elements.detailsList.replaceChildren();
  appendDetail("State", message);
}
