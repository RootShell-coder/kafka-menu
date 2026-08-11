import type { ConsumerGroupRow, GroupOffsetRow } from "../api/types";
import { elements } from "./dom";
import { dispatchGroupOffsetsNext, dispatchGroupOffsetsPrevious, dispatchGroupSelect } from "./events";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount } from "./utils";
import { reconcileTableRows, setCellText } from "./table-row-reconcile";
import { consumerGroupLagTimeline, stalledConsumerGroupPartitions } from "./consumer-group-insights";

type HeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderConsumerGroups(renderHeader: HeaderRenderer, appendDetail: DetailAppender): void {
  const rows = (state.data?.consumer_groups ?? []).filter((group) => !state.filter || Object.values(group).some((value) => String(value).toLowerCase().includes(state.filter)));
  elements.topicCount.textContent = formatRowCount(rows.length);
  renderHeader(["Group", "State", "Protocol Type", "Protocol", "Members", "Total lag"]);
  makeLagHeaderStatic();
  if (!rows.length) {
		elements.topicsBody.replaceChildren();
    appendEmpty(state.data?.error_message || (state.filter ? "No matching consumer groups" : "No consumer groups"), appendDetail);
    return;
  }
  if (!rows.some((group) => group.group_id === state.selectedGroup)) state.selectedGroup = rows[0]?.group_id ?? null;
	reconcileTableRows(elements.topicsBody, rows, (group) => group.group_id, createGroupRow, updateGroupRow);
	elements.detailsActions.replaceChildren();
  renderDetails(rows.find((group) => group.group_id === state.selectedGroup) ?? null, appendDetail);
}

function createGroupRow(): HTMLTableRowElement {
  const row = document.createElement("tr");
	for (let index = 0; index < 6; index++) row.append(document.createElement("td"));
	bindSelectableRow(row, false, () => {
		const groupID = row.dataset.rowKey;
		if (!groupID) return;
		state.selectedGroup = groupID;
		dispatchGroupSelect(groupID);
		renderConsumerGroups(() => undefined, appendDetailNode);
	});
	return row;
}

function updateGroupRow(row: HTMLTableRowElement, group: ConsumerGroupRow): void {
  const selected = group.group_id === state.selectedGroup;
	row.classList.toggle("selected", selected);
	row.setAttribute("aria-selected", String(selected));
	const values = [group.group_id, group.state || "-", group.protocol_type || "-", group.protocol || "-", String(group.members), group.lag_available ? String(group.total_lag) : "Unavailable"];
	for (let index = 0; index < values.length; index++) setCellText(row.cells[index], values[index]);
	row.cells[0].title = group.group_id;
	row.cells[5].title = group.lag_stale
		? `${group.offset_count} committed offsets; showing the last confirmed lag while refresh is unavailable`
		: group.lag_available ? `${group.offset_count} committed offsets` : state.consumerGroupLagError || "Lag is unavailable";
}

function appendDetailNode(label: string, value: string): void {
	const term = document.createElement("dt"); term.textContent = label;
	const description = document.createElement("dd"); description.textContent = value;
	elements.detailsList.append(term, description);
}

function renderDetails(group: ConsumerGroupRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  if (!group) return appendDetail("State", "No selected row");
  appendDetail("Group", group.group_id);
  appendDetail("State", group.state || "-");
  appendDetail("Protocol type", group.protocol_type || "-");
  appendDetail("Protocol", group.protocol || "-");
  appendDetail("Members", String(group.members));
  appendDetail("Total lag", group.lag_available ? `${group.total_lag} across ${group.offset_count} committed offsets` : state.consumerGroupLagError || "Unavailable");
  const clusterID = state.data?.active_cluster.id ?? "";
  appendDetail("Lag timeline", consumerGroupLagTimeline(clusterID, group.group_id));
  if (group.coordinator_address || group.coordinator_id !== undefined) appendDetail("Coordinator", `${group.coordinator_id ?? "-"} ${group.coordinator_address ?? ""}`.trim());
  for (const member of group.member_details ?? []) {
    const identity = member.group_instance_id ? `${member.member_id} (${member.group_instance_id})` : member.member_id;
    const assignments = (member.assignments ?? []).flatMap((assignment) => (assignment.partitions ?? []).map((partition) => `${assignment.topic}:${partition}`));
    appendDetail(`Member ${identity}`, `${member.client_id || "-"} @ ${member.client_host || "-"}; ${assignments.join(", ") || "no assignment"}`);
  }
  if (group.members_truncated) appendDetail("Members", "Showing the first 1000 members");
  if (state.groupOffsetsState === "loading" && state.selectedGroup === group.group_id) return appendDetail("Offsets", "Loading");
  if (state.groupOffsetsState === "error" && state.selectedGroup === group.group_id) return appendDetail("Offsets", state.groupOffsetsError);
  appendOffsetSummary(state.selectedGroupOffsets, appendDetail);
  appendDetail("Stalled partitions", stalledConsumerGroupPartitions(clusterID, group.group_id, state.selectedGroupOffsets));
  appendDetail("Offset page", `${state.selectedGroupOffsets.length} loaded of ${state.groupOffsetsTotal}; page ${state.groupOffsetsTokens.length + 1}`);
  appendOffsetActions();
}

function appendOffsetSummary(offsets: GroupOffsetRow[], appendDetail: DetailAppender): void {
  if (!offsets.length) return appendDetail("Offsets", "No loaded offsets");
  const totalLag = offsets.reduce((sum, offset) => sum + Math.max(offset.lag, 0), 0);
  appendDetail("Offsets loaded", String(offsets.length));
  appendDetail("Topics", String(new Set(offsets.map((offset) => offset.topic)).size));
  appendDetail("Total lag", String(totalLag));
  const largest = [...offsets].sort((a, b) => b.lag - a.lag)[0];
  appendDetail("Largest lag", largest ? `${largest.topic}:${largest.partition} lag ${largest.lag}` : "-");
}

function appendOffsetActions(): void {
  const previous = actionButton("Previous offsets", dispatchGroupOffsetsPrevious, state.groupOffsetsTokens.length === 0 || state.groupOffsetsState === "loading");
  const next = actionButton("Next offsets", dispatchGroupOffsetsNext, !state.groupOffsetsNextToken || state.groupOffsetsState === "loading");
  elements.detailsActions.append(previous, next);
}

function actionButton(label: string, action: () => void, disabled: boolean): HTMLButtonElement {
  const button = document.createElement("button");
  button.type = "button"; button.className = "action-button"; button.textContent = label; button.disabled = disabled; button.addEventListener("click", action);
  return button;
}

function appendEmpty(message: string, appendDetail: DetailAppender): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="6" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  elements.detailsList.replaceChildren();
  appendDetail("State", "No selected row");
}

function makeLagHeaderStatic(): void {
  const header = elements.topicsBody.closest("table")?.querySelector("thead tr")?.lastElementChild;
  if (!(header instanceof HTMLTableCellElement)) return;
  header.replaceChildren(); header.textContent = "Total lag"; header.setAttribute("aria-sort", "none");
}
