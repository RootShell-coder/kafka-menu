import type { TopicRow } from "../api/types";
import { elements } from "./dom";
import { dispatchTopicWorkspaceView } from "./events";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount, statusBadge } from "./utils";

type TableHeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderTopics(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
  const rows = (state.data?.topics ?? []).filter((topic) => !state.filter || Object.values(topic).some((value) => String(value).toLowerCase().includes(state.filter)));
  elements.topicCount.textContent = formatRowCount(rows.length);
  renderTableHeader(["Name", "Partitions", "Replication", "Internal", "Cleanup", "Retention"]);

  if (rows.length === 0) {
    const row = document.createElement("tr");
    row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(emptyMessage(state.data?.error_message, state.filter ? "No matching topics" : "No topics"))}</td>`;
    elements.topicsBody.replaceChildren(row);
    renderTopicDetails(null, appendDetail);
    return;
  }
  if (!rows.some((topic) => topic.name === state.selectedTopic)) state.selectedTopic = rows[0]?.name ?? null;
  syncTopicRows(rows);
  renderTopicDetails(rows.find((topic) => topic.name === state.selectedTopic) ?? null, appendDetail);
}

function syncTopicRows(topics: TopicRow[]): void {
  const existing = new Map([...elements.topicsBody.querySelectorAll<HTMLTableRowElement>("tr[data-topic]")].map((row) => [row.dataset.topic ?? "", row]));
  for (const topic of topics) {
    const row = existing.get(topic.name) ?? createTopicRow(topic.name);
    existing.delete(topic.name);
    updateTopicRow(row, topic);
    elements.topicsBody.append(row);
  }
  for (const row of existing.values()) row.remove();
  for (const row of [...elements.topicsBody.rows]) if (!row.dataset.topic) row.remove();
}

function createTopicRow(topicName: string): HTMLTableRowElement {
  const row = document.createElement("tr");
  row.dataset.topic = topicName;
  row.innerHTML = "<td></td><td></td><td></td><td></td><td></td><td></td>";
  bindSelectableRow(row, false, () => {
    state.selectedTopic = topicName;
    state.selectedMessageTopic = topicName;
    dispatchTopicWorkspaceView("overview");
  });
  return row;
}

function updateTopicRow(row: HTMLTableRowElement, topic: TopicRow): void {
  const selected = topic.name === state.selectedTopic;
  row.classList.toggle("selected", selected);
  row.setAttribute("aria-selected", String(selected));
  row.cells[0].title = topic.name;
  setText(row.cells[0], topic.name);
  setText(row.cells[1], String(topic.partitions));
  setText(row.cells[2], String(topic.replication_factor));
  setHTML(row.cells[3], topic.internal ? statusBadge("Internal", "neutral") : "-");
  setText(row.cells[4], topic.cleanup_policy);
  setText(row.cells[5], topic.retention);
}

function setText(cell: HTMLTableCellElement, value: string): void { if (cell.textContent !== value) cell.textContent = value; }
function setHTML(cell: HTMLTableCellElement, value: string): void { if (cell.innerHTML !== value) cell.innerHTML = value; }

function renderTopicDetails(topic: TopicRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  if (!topic) return appendDetail("State", "No selected row");
  appendDetail("Topic", topic.name);
  appendDetail("Partitions", String(topic.partitions));
  appendDetail("Replication", String(topic.replication_factor));
  appendDetail("Internal", topic.internal ? "Internal topic" : "User topic");
  appendDetail("Cleanup", topic.cleanup_policy);
  appendDetail("Retention", topic.retention);
  if (state.topicDetailState === "loading" && state.selectedTopic === topic.name) return appendDetail("Details", "Loading");
  if (state.topicDetailState === "error" && state.selectedTopic === topic.name) return appendDetail("Details", state.topicDetailError);
  const detail = state.selectedTopicDetail;
  if (!detail || detail.name !== topic.name) return appendDetail("Details", "Not loaded");
  appendDetail("Partitions loaded", String(detail.partitions.length));
  appendDetail("Config entries", String(detail.config_entries.length));
  appendDetail("Leaders", leaderSummary(detail.partitions));
  appendDetail("Replicas", replicaSummary(detail.partitions));
  const offline = detail.partitions.reduce((total, partition) => total + (partition.offline_replicas?.length ?? 0), 0);
  appendDetail("Offline replicas", offline ? String(offline) : "None");
  appendDetail("Offset range", offsetSummary(detail.partitions));
  appendDetail("Configs", configSummary(detail.config_entries));
}

function leaderSummary(partitions: { id: number; leader: number }[]): string {
  return partitions.length ? partitions.slice(0, 8).map((partition) => `${partition.id}:${partition.leader}`).join(", ") : "-";
}

function replicaSummary(partitions: { replicas: number[] }[]): string {
  return partitions.length ? [...new Set(partitions.map((partition) => partition.replicas.join(",")))].slice(0, 4).join(" | ") || "-" : "-";
}

function offsetSummary(partitions: { oldest: number; newest: number }[]): string {
  if (!partitions.length) return "-";
  return `${Math.min(...partitions.map((partition) => partition.oldest))} .. ${Math.max(...partitions.map((partition) => partition.newest))}`;
}

function configSummary(configs: { name: string; value?: string; sensitive: boolean }[]): string {
  return configs.filter((config) => !config.sensitive).slice(0, 5).map((config) => `${config.name}=${config.value || ""}`).join(", ") || "-";
}

function emptyMessage(errorMessage: string | undefined, fallback: string): string {
  return errorMessage ? `Kafka integration unavailable: ${errorMessage}` : fallback;
}
