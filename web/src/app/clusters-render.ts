import type { ClusterRow } from "../api/types";
import { connectionMessage, technicalConnectionError } from "./cluster-connection";
import { assignSelectedClusterMember, canManageClusterMembers, principalKey, principalLabel, removeSelectedClusterMember } from "./cluster-members";
import { createPrincipalCombobox } from "./principal-combobox";
import { elements } from "./dom";
import { dispatchClusterSelect } from "./events";
import { state } from "./state";
import { bindSelectableRow, escapeAttribute, escapeHTML, formatRowCount, statusBadge } from "./utils";

export function renderClusters(renderTableHeader: (labels: string[]) => void, appendDetail: (label: string, value: string) => void): void {
  const rows = state.clusters.filter((cluster) => {
    if (!state.filter) {
      return true;
    }
    return Object.values(cluster).some((value) => String(value).toLowerCase().includes(state.filter));
  });

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Name", "Kafka version", "Compatibility", "Active", "Connection", "Enabled", "Read only", "TLS", "SASL"]);

  if (state.clustersState === "loading") {
    appendEmptyRow("Loading clusters");
    renderClusterDetails(null, appendDetail);
    return;
  }

  if (state.clustersState === "error") {
    appendEmptyRow(state.clustersError);
    renderClusterDetails(null, appendDetail);
    return;
  }

  if (rows.length === 0) {
    appendEmptyRow("No clusters");
    renderClusterDetails(null, appendDetail);
    return;
  }

  if (!rows.some((cluster) => cluster.id === state.selectedClusterID)) {
    state.selectedClusterID = rows[0]?.id ?? null;
  }

  for (const cluster of rows) {
    const row = document.createElement("tr");
    if (cluster.id === state.selectedClusterID) {
      row.className = "selected";
    }
    row.innerHTML = `
      <td title="${escapeAttribute(cluster.name)}">${escapeHTML(cluster.name || cluster.id)}</td>
      <td>${cluster.kafka_version ? escapeHTML(cluster.kafka_version) : statusBadge("Required", "danger")}</td>
      <td>${compatibilityBadge(cluster)}</td>
      <td>${cluster.active ? statusBadge("Active", "success") : "-"}</td>
      <td>${connectionBadge(cluster)}</td>
      <td>${cluster.enabled ? statusBadge("Enabled", "success") : statusBadge("Disabled", "warning")}</td>
      <td>${cluster.readonly ? statusBadge("Read only", "warning") : statusBadge("Writable", "success")}</td>
      <td>${cluster.tls_enabled ? statusBadge("TLS", "success") : "-"}</td>
      <td>${escapeHTML(cluster.sasl_mechanism || "-")}</td>
    `;
    bindSelectableRow(row, cluster.id === state.selectedClusterID, () => {
      state.selectedClusterID = cluster.id;
      dispatchClusterSelect(cluster.id);
      renderClusters(renderTableHeader, appendDetail);
    });
    elements.topicsBody.append(row);
  }

  renderClusterDetails(rows.find((cluster) => cluster.id === state.selectedClusterID) ?? null, appendDetail);
}

function renderClusterDetails(cluster: ClusterRow | null, appendDetail: (label: string, value: string) => void): void {
  elements.detailsList.replaceChildren();
  elements.detailsActions.replaceChildren();
  if (!cluster) {
    appendDetail("State", state.clustersState === "idle" ? "Not loaded" : "No selected row");
    return;
  }
  appendDetail("ID", cluster.id || "-");
  appendDetail("Name", cluster.name || "-");
  appendDetail("State", cluster.active ? "Active" : "Inactive");
  appendDetail("Bootstrap", cluster.bootstrap_servers.join(",") || "-");
  appendDetail("Enabled", cluster.enabled ? "Enabled" : "Disabled");
  appendDetail("Read only", cluster.readonly ? "Read only" : "Writable");
  appendDetail("TLS", cluster.tls_enabled ? "Configured" : "Not configured");
  if (cluster.tls_enabled) {
    appendDetail("TLS server name", cluster.tls_server_name || "Broker host");
    appendDetail("Minimum TLS", cluster.tls_min_version || "1.2");
  }
  appendDetail("SASL", cluster.sasl_mechanism || "-");
  appendDetail("Kafka version", cluster.kafka_version || "Required before activation");
  appendDetail("Kafka compatibility", compatibilityText(cluster));
  if (cluster.kafka_capability_probed_at) appendDetail("Capability probe", `${cluster.kafka_capability_probed_at}${cluster.kafka_capability_stale ? " (stale)" : ""}`);
  appendDetail("Client ID", cluster.client_id || "kafkamenu");
  appendDetail("Rack ID", cluster.rack_id || "-");
  appendDetail("Metadata refresh", cluster.metadata_refresh_ms ? `${cluster.metadata_refresh_ms} ms` : "Sarama default (600000 ms)");
  appendDetail("Metadata retries", cluster.metadata_retry_max ? String(cluster.metadata_retry_max) : "Sarama default (3)");
  appendDetail("Metadata backoff", cluster.metadata_backoff_ms ? `${cluster.metadata_backoff_ms} ms` : "Sarama default (250 ms)");
  appendDetail("Network timeouts", [cluster.dial_timeout_ms, cluster.read_timeout_ms, cluster.write_timeout_ms].some(Boolean) ? `${cluster.dial_timeout_ms || "default"} / ${cluster.read_timeout_ms || "default"} / ${cluster.write_timeout_ms || "default"} ms` : "Request timeout default");
  appendDetail("Produce acknowledgements", cluster.produce_required_acks || "All (default)");
  appendDetail("Produce idempotence", cluster.produce_idempotence || "Enabled (default)");
  appendDetail("Produce retries", cluster.produce_retry_max ? `${cluster.produce_retry_max} / ${cluster.produce_retry_backoff_ms || 100} ms` : "3 / 100 ms (default)");
  appendDetail("Produce compression", cluster.produce_compression || "None (default)");
  appendDetail("Produce partitioning", cluster.produce_partitioner || "Hash (default)");
  appendDetail("Produce limits", `${cluster.produce_max_record_bytes || 1000000} record / ${cluster.produce_max_request_bytes || 10485760} request bytes`);
  appendDetail("Platform endpoints", cluster.active ? "Manage from the top action bar" : "Select the cluster to manage");
  if (cluster.description) {
    appendDetail("Description", cluster.description);
  }
  renderClusterMembers(appendDetail);
  if (state.clusterTestState === "loading") {
    appendDetail("Test connection", "Loading");
    return;
  }
  if (state.clusterTestState === "error") {
    appendDetail("Connection", "Offline");
    appendDetail("Problem", connectionMessage(state.clusterTestError));
    appendDetail("Technical details", technicalConnectionError(state.clusterTestError));
    return;
  }
  if (state.clusterTestState === "ready") {
    appendDetail("Connection", "Online");
    for (const metric of state.clusterTestMetrics.slice(0, 4)) {
      appendDetail(metric.label, `${metric.value} ${metric.detail}`.trim());
    }
  } else {
    appendDetail("Connection", "Not checked");
  }
}

function renderClusterMembers(appendDetail: (label: string, value: string) => void): void {
  if (!canManageClusterMembers()) return;
  if (state.clusterMembersState === "loading") {
    appendDetail("Members", "Loading");
    return;
  }
  if (state.clusterMembersState === "error") {
    appendDetail("Members", state.clusterMembersError || "Unavailable");
    return;
  }
  appendDetail("Members", String(state.clusterMembers.length));

  const assignedKeys = new Set(state.clusterMembers.map((member) => `${member.principal_source}\u0000${member.principal_id}`));
  const available = state.identityPrincipals.filter((principal) => !assignedKeys.has(principalKey(principal)));
  const add = createPrincipalCombobox(available.map((principal) => ({key:principalKey(principal),label:principalLabel(principal),search:[principal.email,principal.username].filter(Boolean).join(" ")})), "Search email or username");
  const addButton = detailButton("Assign", () => void assignSelectedClusterMember(add.value()), true);
  add.input.setAttribute("aria-label", "Search user to assign");
  if (available.length === 0) add.input.placeholder = "No users available";
  add.input.disabled = available.length === 0;
  add.input.addEventListener("input", () => { addButton.disabled = !add.value(); });
  elements.detailsActions.append(add.input, add.list, addButton);
  if (state.clusterMembers.length > 0) {
    const remove = createPrincipalCombobox(state.clusterMembers.map((member) => ({key:`${member.principal_source}\u0000${member.principal_id}`,label:principalLabel({source:member.principal_source,id:member.principal_id,username:member.username,email:member.email}),search:[member.email,member.username].filter(Boolean).join(" ")})), "Search assigned user");
    const removeButton = detailButton("Remove", () => void removeSelectedClusterMember(remove.value()), true, true);
    remove.input.setAttribute("aria-label", "Search assigned cluster member");
    remove.input.addEventListener("input", () => { removeButton.disabled = !remove.value(); });
    elements.detailsActions.append(remove.input, remove.list, removeButton);
  }
}

function detailButton(label: string, action: () => void, disabled: boolean, danger = false): HTMLButtonElement {
  const button = document.createElement("button");
  button.type = "button";
  button.className = `action-button${danger ? " danger" : ""}`;
  button.textContent = label;
  button.disabled = disabled;
  button.addEventListener("click", action);
  return button;
}

function connectionBadge(cluster: ClusterRow): string {
  if (!cluster.enabled) {
    return statusBadge("Disabled", "neutral");
  }
  const connection = state.clusterConnections[cluster.id];
  if (connection?.state === "loading") {
    return statusBadge("Checking", "warning");
  }
  if (connection?.state === "ready") {
    return statusBadge("Online", "success");
  }
  if (connection?.state === "error") {
    return statusBadge("Offline", "danger");
  }
  return statusBadge("Not checked", "neutral");
}

function compatibilityBadge(cluster: ClusterRow): string {
  if (cluster.kafka_compatible === undefined) return statusBadge("Not probed", "neutral");
  if (!cluster.kafka_compatible) return statusBadge("Mismatch", "danger");
  if (cluster.kafka_mixed_version) return statusBadge("Mixed", "warning");
  if (cluster.kafka_capability_stale) return statusBadge("Stale", "warning");
  return statusBadge("Compatible", "success");
}

function compatibilityText(cluster: ClusterRow): string {
  if (cluster.kafka_compatible === undefined) return "Not probed";
  if (!cluster.kafka_compatible) return cluster.kafka_compatibility_error || "Compatibility mismatch";
  const profile = cluster.kafka_mixed_version ? "Mixed broker profiles" : "Common broker profile";
  return `${profile}; ${cluster.kafka_observed_brokers} broker(s)${cluster.kafka_capability_stale ? "; stale snapshot" : ""}`;
}

function appendEmptyRow(message: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="9" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
}
