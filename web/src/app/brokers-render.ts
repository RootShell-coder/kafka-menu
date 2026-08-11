import type { BrokerConfigRow, BrokerRow, BrokerStorageReplicaRow } from "../api/types";
import { elements } from "./dom";
import { renderScreenActions } from "./screen-actions";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount, statusBadge } from "./utils";

type TableHeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderBrokers(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
	if (state.brokerView === "configs") { renderBrokerConfigs(renderTableHeader, appendDetail); return; }
	if (state.brokerView === "storage") {
		renderBrokerStorage(renderTableHeader, appendDetail);
		return;
	}
  const rows = (state.data?.brokers ?? []).filter((broker) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(broker).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["ID", "Node status", "Response time", "Address", "Role", "Leaders", "Replicas", "Lagging", "Disk used"]);

  if (rows.length === 0) {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="9" class="empty-cell">${escapeHTML(resourceEmptyMessage(state.data?.error_message, state.filter ? "No matching brokers" : "No brokers"))}</td>`;
    elements.topicsBody.append(row);
    renderBrokerDetails(null, appendDetail);
    return;
  }

  if (!rows.some((broker) => broker.id === state.selectedBroker)) {
    state.selectedBroker = rows[0]?.id ?? null;
  }

  for (const broker of rows) {
    const row = document.createElement("tr");
    if (broker.id === state.selectedBroker) {
      row.className = "selected";
    }
    const nodeStatus = broker.status_stale
      ? statusBadge("Unknown", "warning")
      : statusBadge(broker.connected ? "Online" : "Offline", broker.connected ? "success" : "danger");
    const leaderAverage = average(rows.filter((item) => item.leadership_available).map((item) => item.leader_count));
    const replicaAverage = average(rows.filter((item) => item.metrics_available).map((item) => item.replica_count));
    row.innerHTML = `
      <td>${broker.id}</td>
      <td>${nodeStatus}</td>
      <td>${broker.latency_available ? `${broker.latency_ms} ms` : "-"}</td>
      <td title="${escapeAttribute(broker.addr)}">${escapeHTML(broker.addr)}</td>
      <td>${broker.controller ? statusBadge("Controller", "success") : "Broker"}</td>
      <td title="${broker.leadership_available ? escapeAttribute(skewLabel(broker.leader_count, leaderAverage)) : ""}">${broker.leadership_available ? broker.leader_count : "-"}</td>
      <td title="${broker.metrics_available ? escapeAttribute(skewLabel(broker.replica_count, replicaAverage)) : ""}">${broker.metrics_available ? broker.replica_count : "-"}</td>
      <td>${broker.metrics_available ? broker.lagging_replica_count : "-"}</td>
      <td>${broker.metrics_available ? escapeHTML(brokerDiskUsage(broker)) : "-"}</td>
    `;
    bindSelectableRow(row, broker.id === state.selectedBroker, () => {
      state.selectedBroker = broker.id;
      renderBrokers(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderBrokerDetails(rows.find((broker) => broker.id === state.selectedBroker) ?? null, appendDetail);
}

function renderBrokerConfigs(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
	const rows = state.brokerConfigs;
	elements.topicCount.textContent = `${rows.length} loaded of ${state.brokerConfigsTotal}`; elements.topicsBody.replaceChildren();
	renderTableHeader(["Broker", "Name", "Value", "Source", "Mutable", "Default", "Type"]);
	if (state.brokerConfigsState === "loading") { renderEmptyRow("Loading broker configs", 7); renderBrokerConfigDetails(null, appendDetail); return; }
	if (state.brokerConfigsState === "error") { renderEmptyRow(state.brokerConfigsError, 7); renderBrokerConfigDetails(null, appendDetail); return; }
	if (rows.length === 0) { renderEmptyRow(state.filter ? "No matching broker configs" : "No broker configs", 7); renderBrokerConfigDetails(null, appendDetail); return; }
	for (const config of rows) {
		const row = document.createElement("tr");
		const selected = config.broker_id === state.selectedBroker && config.name === state.selectedBrokerConfigName;
		if (selected) row.className = "selected";
		const value = config.sensitive ? statusBadge("Sensitive", "neutral") : escapeHTML(config.value ?? "");
		row.innerHTML = `<td>${config.broker_id}</td><td>${escapeHTML(config.name)}</td><td>${value}</td><td>${escapeHTML(config.source)}</td><td>${config.readonly || config.sensitive ? "No" : statusBadge("Mutable", "success")}</td><td>${config.default ? "Yes" : "No"}</td><td>${config.type}</td>`;
		bindSelectableRow(row, selected, () => { state.selectedBrokerConfigName = config.name; renderScreenActions(); renderBrokerConfigs(renderTableHeader, appendDetail); }); elements.topicsBody.append(row);
	}
	renderBrokerConfigDetails(rows.find((item) => item.broker_id === state.selectedBroker && item.name === state.selectedBrokerConfigName) ?? rows[0] ?? null, appendDetail);
}

function renderBrokerConfigDetails(config: BrokerConfigRow | null, appendDetail: DetailAppender): void {
	elements.detailsList.replaceChildren(); if (!config) { appendDetail("State", state.brokerConfigsError || "No selected config"); return; }
	appendDetail("Broker", String(config.broker_id)); appendDetail("Name", config.name);
	appendDetail("Value", config.sensitive ? "Not available" : config.value ?? ""); appendDetail("Source", config.source);
	appendDetail("Mutable", !config.readonly && !config.sensitive ? "Yes" : "No"); appendDetail("Default", config.default ? "Yes" : "No");
	appendDetail("Type", String(config.type)); if (config.documentation) appendDetail("Documentation", config.documentation);
	if (!config.sensitive && config.synonyms.length) appendDetail("Synonyms", config.synonyms.map((item) => `${item.name}=${item.value ?? ""} (${item.source})`).join("; "));
}

function renderBrokerStorage(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
	const rows = state.brokerStorage.filter((replica) => !state.filter || Object.values(replica).some((value) => String(value).toLowerCase().includes(state.filter)));
	elements.topicCount.textContent = `${rows.length} loaded of ${state.brokerStorageTotal}`;
	elements.topicsBody.replaceChildren();
	renderTableHeader(["Broker", "Directory", "Topic", "Partition", "Size", "Lag", "State"]);
	if (state.brokerStorageState === "loading") { renderEmptyRow("Loading broker storage", 7); renderBrokerStorageDetails(null, appendDetail); return; }
	if (state.brokerStorageState === "error") { renderEmptyRow(state.brokerStorageError, 7); renderBrokerStorageDetails(null, appendDetail); return; }
	if (rows.length === 0) { renderEmptyRow(state.filter ? "No matching replicas" : "No broker storage replicas", 7); renderBrokerStorageDetails(null, appendDetail); return; }
	for (const replica of rows) {
		const row = document.createElement("tr");
		row.innerHTML = `<td>${replica.broker_id}</td><td title="${escapeAttribute(replica.path)}">${escapeHTML(replica.path)}</td><td>${escapeHTML(replica.topic)}</td><td>${replica.partition}</td><td data-sort-value="${replica.size_bytes}">${formatBytes(replica.size_bytes)}</td><td>${replica.offset_lag}</td><td>${replica.temporary ? statusBadge("Future", "warning") : "Current"}</td>`;
		bindSelectableRow(row, false, () => renderBrokerStorageDetails(replica, appendDetail));
		elements.topicsBody.append(row);
	}
	renderBrokerStorageDetails(rows[0] ?? null, appendDetail);
}

function renderBrokerStorageDetails(replica: BrokerStorageReplicaRow | null, appendDetail: DetailAppender): void {
	elements.detailsList.replaceChildren();
	if (!replica) { appendDetail("State", state.brokerStorageError || "No selected replica"); return; }
	appendDetail("Broker", String(replica.broker_id)); appendDetail("Directory", replica.path);
	appendDetail("Topic partition", `${replica.topic}[${replica.partition}]`); appendDetail("Replica size", formatBytes(replica.size_bytes));
	appendDetail("Offset lag", String(replica.offset_lag)); appendDetail("Directory capacity", formatBytes(replica.total_bytes));
	appendDetail("Directory usable", formatBytes(replica.usable_bytes)); appendDetail("Replica state", replica.temporary ? "Future" : "Current");
}

function renderEmptyRow(message: string, columns: number): void {
	const row = document.createElement("tr"); row.innerHTML = `<td colspan="${columns}" class="empty-cell">${escapeHTML(message)}</td>`; elements.topicsBody.append(row);
}

function formatBytes(value: number): string {
	if (!Number.isFinite(value) || value < 0) return "-";
	if (value < 1024) return `${value} B`;
	const units = ["KiB", "MiB", "GiB", "TiB"]; let size = value; let unit = -1;
	do { size /= 1024; unit += 1; } while (size >= 1024 && unit < units.length - 1);
	return `${size.toFixed(size >= 10 ? 1 : 2)} ${units[unit]}`;
}
function renderBrokerDetails(broker: BrokerRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  if (!broker) {
    appendDetail("State", "No selected row");
    return;
  }
  appendDetail("Broker", String(broker.id));
  appendDetail("Address", broker.addr);
  appendDetail("Host", broker.host);
  appendDetail("Port", broker.port);
  appendDetail("Rack", broker.rack || "-");
  appendDetail("Controller", broker.controller ? "Controller" : "No");
  appendDetail("Node status", broker.status_stale ? "Unknown (last known topology)" : broker.connected ? "Online" : "Offline");
  appendDetail("Response time", broker.latency_available ? `${broker.latency_ms} ms` : "-");
  appendDetail("Last checked", broker.checked_at ? formatTimestamp(broker.checked_at) : "-");
  appendDetail("Queue", String(broker.response_queue));
	appendDetail("Leadership snapshot", broker.leadership_available ? "Available" : "Unknown");
	if (broker.leadership_available) {
		const peers = state.data?.brokers?.filter((item) => item.leadership_available) ?? [];
		appendDetail("Partition leaders", `${broker.leader_count} (${skewLabel(broker.leader_count, average(peers.map((item) => item.leader_count)))})`);
		appendDetail("Preferred leaders", `${broker.preferred_leader_count}/${broker.leader_count}`);
		appendDetail("Leadership checked", broker.leadership_checked_at ? formatTimestamp(broker.leadership_checked_at) : "-");
	}
	appendDetail("Replica metrics", broker.metrics_available ? "Available" : state.brokerMetricsError || "Unknown");
	if (broker.metrics_available) {
		appendDetail("Metrics checked", broker.metrics_checked_at ? formatTimestamp(broker.metrics_checked_at) : "-");
    appendDetail("Log directories", String(broker.log_directory_count));
    appendDetail("Replicas", String(broker.replica_count));
    const metricPeers = state.data?.brokers?.filter((item) => item.metrics_available) ?? [];
		appendDetail("Replica skew", skewLabel(broker.replica_count, average(metricPeers.map((item) => item.replica_count))));
		appendDetail("Lagging replicas", String(broker.lagging_replica_count));
		appendDetail("Replica offset lag", `total ${broker.total_offset_lag}, max ${broker.max_offset_lag}`);
    appendDetail("Future replicas", String(broker.future_replica_count));
    appendDetail("Replica data", formatBytes(broker.replica_size_bytes));
		appendDetail("Disk", broker.total_bytes > 0
			? `${brokerDiskUsage(broker)} (${formatBytes(broker.usable_bytes)} usable of ${formatBytes(broker.total_bytes)})`
			: `${formatBytes(broker.replica_size_bytes)} replica data (capacity unavailable)`);
  }
  const supported = state.clusterFeatures.filter((feature) => feature.supported).length;
  appendDetail("Operator APIs", `${supported}/${state.clusterFeatures.length} supported`);
  const versions = state.brokerAPIVersions.filter((version) => version.broker_id === broker.id);
  appendDetail("Kafka APIs", versions.length ? `${versions.length} advertised` : "Unavailable");
  const unavailable = state.clusterFeatures.filter((feature) => !feature.supported).slice(0, 3);
  if (unavailable.length) {
    appendDetail("Unavailable operations", unavailable.map((feature) => feature.name).join(", "));
  }
  if (broker.connection_error) {
    appendDetail("Connection problem", broker.connection_error);
  }
}

function brokerDiskUsage(broker: BrokerRow): string {
	if (broker.total_bytes <= 0) return formatBytes(broker.replica_size_bytes);
  const used = Math.max(0, broker.total_bytes - broker.usable_bytes);
  return `${Math.min(100, Math.round(used / broker.total_bytes * 100))}%`;
}

function average(values: number[]): number { return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : 0; }
function skewLabel(value: number, mean: number): string {
	if (mean === 0) return value === 0 ? "balanced" : "no cluster baseline";
	const percent = Math.round((value - mean) / mean * 100);
	return `${percent >= 0 ? "+" : ""}${percent}% vs cluster average ${mean.toFixed(1)}`;
}

function formatTimestamp(value: string): string { const date = new Date(value); return Number.isNaN(date.getTime()) ? value : date.toLocaleString(); }
function resourceEmptyMessage(errorMessage: string | undefined, fallback: string): string { return errorMessage ? `Kafka integration unavailable: ${errorMessage}` : fallback; }
