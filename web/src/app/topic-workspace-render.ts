import type { ConsumerGroupRow, TopicConfigRow, TopicDetailRow } from "../api/types";
import { elements } from "./dom";
import { renderMessages } from "./messages-render";
import { state } from "./state";
import { escapeHTML, formatRowCount, statusBadge } from "./utils";

type HeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderTopicWorkspace(renderHeader: HeaderRenderer, appendDetail: DetailAppender, renderDirectory: () => void): void {
  if (state.topicWorkspaceView === "directory" || !state.selectedTopic) {
    renderDirectory();
    return;
  }
  if (state.topicWorkspaceView === "messages") {
    renderMessages(renderHeader, appendDetail);
    return;
  }
  hideMessageControls();
  if (state.topicWorkspaceView === "consumer-groups") {
    renderTopicConsumerGroups(renderHeader, appendDetail);
    return;
  }
  const detail = currentDetail();
  if (!detail) {
    renderStateRow(renderHeader, appendDetail);
    return;
  }
  if (state.topicWorkspaceView === "partitions") renderPartitions(detail, renderHeader, appendDetail);
  else if (state.topicWorkspaceView === "configuration") renderConfiguration(detail, renderHeader, appendDetail);
  else renderOverview(detail, renderHeader, appendDetail);
}

function renderOverview(detail: TopicDetailRow, renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  renderHeader(["Property", "Value"]);
  elements.topicsBody.replaceChildren();
  const replicas = new Set(detail.partitions.flatMap((partition) => partition.replicas));
  const rows: [string, string][] = [
    ["Topic", detail.name], ["Kind", detail.internal ? "Internal" : "User topic"],
    ["Partitions", String(detail.partitions.length)], ["Brokers hosting replicas", String(replicas.size)],
    ["Messages", String(detail.partitions.reduce((sum, item) => sum + Math.max(0, item.newest - item.oldest), 0))],
    ["Configuration entries", String(detail.config_entries.length)],
  ];
  for (const [label, value] of rows) appendCells(label, value);
  elements.topicCount.textContent = formatRowCount(rows.length);
  renderTopicDetails(detail, appendDetail);
}

function renderPartitions(detail: TopicDetailRow, renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  renderHeader(["Partition", "Leader", "Leader epoch", "Replicas", "ISR", "Offline", "Oldest", "Newest"]);
  elements.topicsBody.replaceChildren();
  for (const partition of detail.partitions) {
    const row = document.createElement("tr");
    row.innerHTML = `<td>${partition.id}</td><td>${partition.leader}</td><td>${partition.leader_epoch}</td><td>${escapeHTML(partition.replicas.join(", "))}</td><td>${escapeHTML(partition.isr.join(", "))}</td><td>${partition.offline_replicas.length ? statusBadge(partition.offline_replicas.join(", "), "danger") : "-"}</td><td>${partition.oldest}</td><td>${partition.newest}</td>`;
    elements.topicsBody.append(row);
  }
  elements.topicCount.textContent = formatRowCount(detail.partitions.length);
  renderTopicDetails(detail, appendDetail);
}

function renderConfiguration(detail: TopicDetailRow, renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  renderHeader(["Name", "Value", "Source", "Default", "Editable"]);
  elements.topicsBody.replaceChildren();
  for (const config of detail.config_entries) appendConfigRow(config);
  elements.topicCount.textContent = formatRowCount(detail.config_entries.length);
  renderTopicDetails(detail, appendDetail);
}

function appendConfigRow(config: TopicConfigRow): void {
  const row = document.createElement("tr");
  const value = config.sensitive ? "Sensitive" : config.value ?? "";
  row.innerHTML = `<td>${escapeHTML(config.name)}</td><td>${escapeHTML(value)}</td><td>${escapeHTML(config.source)}</td><td>${config.default ? "Yes" : "No"}</td><td>${config.readonly ? "Read only" : "Editable"}</td>`;
  elements.topicsBody.append(row);
}

function renderTopicConsumerGroups(renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  renderHeader(["Group", "State", "Protocol type", "Protocol", "Members", "Total lag"]);
  elements.topicsBody.replaceChildren();
  if (state.topicConsumerGroupsState === "loading") return appendEmpty("Loading consumer groups", 6, appendDetail);
  if (state.topicConsumerGroupsState === "error") return appendEmpty(state.topicConsumerGroupsError, 6, appendDetail);
  if (!state.topicConsumerGroups.length) return appendEmpty("No consumer groups have committed offsets for this topic", 6, appendDetail);
  for (const group of state.topicConsumerGroups) appendConsumerGroup(group);
  renderTopicDetails(currentDetail(), appendDetail);
}

function appendConsumerGroup(group: ConsumerGroupRow): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td>${escapeHTML(group.group_id)}</td><td>${escapeHTML(group.state)}</td><td>${escapeHTML(group.protocol_type)}</td><td>${escapeHTML(group.protocol)}</td><td>${group.members}</td><td>${group.lag_available ? group.total_lag : "Unavailable"}</td>`;
  elements.topicsBody.append(row);
}

function renderStateRow(renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  renderHeader(["State"]);
  const message = state.topicDetailState === "error" ? state.topicDetailError : "Loading topic details";
  appendEmpty(message, 1, appendDetail);
}

function appendEmpty(message: string, columns: number, appendDetail: DetailAppender): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="${columns}" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  elements.topicCount.textContent = "0 rows";
  renderTopicDetails(currentDetail(), appendDetail);
}

function renderTopicDetails(detail: TopicDetailRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  appendDetail("Topic", state.selectedTopic ?? "-");
  appendDetail("Workspace", state.topicWorkspaceView);
  if (!detail) return appendDetail("State", state.topicDetailError || "Loading");
  appendDetail("Partitions", String(detail.partitions.length));
  appendDetail("Configuration entries", String(detail.config_entries.length));
  appendDetail("Internal", detail.internal ? "Yes" : "No");
}

function currentDetail(): TopicDetailRow | null {
  return state.selectedTopicDetail?.name === state.selectedTopic ? state.selectedTopicDetail : null;
}

function appendCells(label: string, value: string): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td>${escapeHTML(label)}</td><td>${escapeHTML(value)}</td>`;
  elements.topicsBody.append(row);
}

function hideMessageControls(): void {
  elements.resourceSelect.hidden = true;
  elements.messageKeyModeControl.hidden = true;
  elements.messageValueModeControl.hidden = true;
  elements.messageReadControls.hidden = true;
}
