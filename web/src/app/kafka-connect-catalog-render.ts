import type { KafkaConnectManagedPlugin } from "../api/kafka-connect-types";
import { elements } from "./dom";
import { kafkaConnectCatalogState, selectKafkaConnectCatalogPlugin } from "./kafka-connect-catalog";
import { bindSelectableRow, escapeHTML, formatRowCount } from "./utils";
import { hasCapability } from "./access";
import { openKafkaConnectPluginRemoveDialog } from "./kafka-connect-plugin-remove-dialog";
import { state } from "./state";

export function renderKafkaConnectCatalog(renderHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const catalog = kafkaConnectCatalogState();
  elements.topicCount.textContent = formatRowCount(catalog.plugins.length);
  elements.topicsBody.replaceChildren();
  renderHeader(["Plugin", "Owner", "Installed version"]);
  if (catalog.state === "loading") return empty("Loading installed plugins", appendDetail);
  if (catalog.state === "error") return empty(catalog.error || "Installed plugin inventory is unavailable", appendDetail);
  if (!catalog.plugins.length) return empty("No managed plugins are installed. Use Install from ZIP to add one.", appendDetail);
  for (const plugin of catalog.plugins) appendPluginRow(plugin, catalog.selectedID);
  renderKafkaConnectCatalogDetails(appendDetail);
}

function appendPluginRow(plugin: KafkaConnectManagedPlugin, selectedID: string | null): void {
  const id = `${plugin.owner}/${plugin.name}`;
  const row = document.createElement("tr");
  if (id === selectedID) row.className = "selected";
  row.innerHTML = `<td>${escapeHTML(plugin.title || plugin.name)}</td><td>${escapeHTML(plugin.owner)}</td><td>${escapeHTML(plugin.installed_version || plugin.version || "-")}</td>`;
  bindSelectableRow(row, id === selectedID, () => void selectKafkaConnectCatalogPlugin(plugin));
  elements.topicsBody.append(row);
}

export function renderKafkaConnectCatalogDetails(appendDetail: (label: string, value: string) => void): void {
  const catalog = kafkaConnectCatalogState();
  elements.detailsList.replaceChildren();
  elements.detailsActions.replaceChildren();
  if (!catalog.selectedID) return appendDetail("State", "No selected plugin");
  if (catalog.detailState === "loading") return appendDetail("State", "Loading plugin details");
  const detail = catalog.detail;
  const plugin = detail?.plugin;
  if (!plugin) return appendDetail("State", catalog.detailError || detail?.error_message || "Plugin details unavailable");
  appendDetail("Plugin", plugin.title || plugin.name);
  appendDetail("Coordinate", plugin.install_coordinate);
  appendDetail("Installed version", plugin.installed_version || plugin.version || "-");
  appendDetail("Worker version", detail.worker_version || "Unavailable");
  if (plugin.installed) {
    const remove = document.createElement("button");
    remove.type = "button"; remove.className = "action-button danger"; remove.textContent = "Remove plugin";
    remove.disabled = !hasCapability("kafka_connect.remove_plugin") || Boolean(state.data?.active_cluster.readonly);
    remove.addEventListener("click", () => openKafkaConnectPluginRemoveDialog(plugin));
    elements.detailsActions.append(remove);
  }
}

function empty(message: string, appendDetail: (label: string, value: string) => void): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="3" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  elements.detailsList.replaceChildren();
  appendDetail("State", message);
}
