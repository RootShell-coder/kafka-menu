import { loadConsumerGroupDetail, loadConsumerGroupOffsets, loadMessages, loadTopicDetail } from "../api/client";
import type { ConsumerGroupRow } from "../api/types";
import { resetMessageDetail } from "./messages-detail";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { rawAvroReadParams } from "./message-raw-avro";
import { messageServerFilterParams } from "./message-server-filters";
import { recordConsumerGroupOffsets } from "./consumer-group-insights";

export async function refreshTopicDetail(name: string): Promise<void> {
  state.topicDetailAbort?.abort();
  const abort = new AbortController();
  state.topicDetailAbort = abort;
  state.selectedTopicDetail = null;
  state.topicDetailState = "loading";
  state.topicDetailError = "";
  renderResourceTable();
  try {
    const detail = await loadTopicDetail(name, abort.signal);
    if (abort.signal.aborted) return;
    state.selectedTopicDetail = detail.topic;
    state.topicDetailState = detail.error_message ? "error" : "ready";
    state.topicDetailError = detail.error_message ?? "";
    renderResourceTable();
  } catch (error) {
    if (isAbort(error)) return;
    state.selectedTopicDetail = null;
    state.topicDetailState = "error";
    state.topicDetailError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.topicDetailAbort === abort) state.topicDetailAbort = null;
  }
}

export function resetTopicDetail(): void {
  state.topicDetailAbort?.abort();
  state.topicDetailAbort = null;
  state.selectedTopicDetail = null;
  state.topicDetailState = "idle";
  state.topicDetailError = "";
}

export async function refreshGroupOffsets(groupID: string, pageToken = ""): Promise<void> {
  state.groupOffsetsAbort?.abort();
  const abort = new AbortController();
  state.groupOffsetsAbort = abort;
	const hasSnapshot = state.selectedGroup === groupID && state.selectedGroupOffsets.length > 0;
	if (!hasSnapshot) state.selectedGroupOffsets = [];
	state.groupOffsetsState = hasSnapshot ? "ready" : "loading";
  state.groupOffsetsError = "";
  renderResourceTable();
  try {
    const [detail, offsets] = await Promise.all([
      loadConsumerGroupDetail(groupID, abort.signal),
      loadConsumerGroupOffsets(groupID, { pageSize: 100, pageToken, filter: "", sort: "topic", order: "asc" }, abort.signal),
    ]);
    if (abort.signal.aborted) return;
    state.selectedGroupOffsets = offsets.offsets ?? [];
    recordConsumerGroupOffsets(state.data?.active_cluster.id ?? "", groupID, state.selectedGroupOffsets);
    state.groupOffsetsTotal = offsets.total ?? 0;
    state.groupOffsetsNextToken = offsets.next_page_token ?? "";
    const selected = state.data?.consumer_groups?.find((group) => group.group_id === groupID);
    if (selected && detail.group) applyConsumerGroupDetail(selected, detail.group);
    state.groupOffsetsState = detail.error_message || offsets.error_message ? "error" : "ready";
    state.groupOffsetsError = detail.error_message || offsets.error_message || "";
    renderResourceTable();
  } catch (error) {
    if (isAbort(error)) return;
		if (!hasSnapshot) {
			state.selectedGroupOffsets = [];
			state.groupOffsetsTotal = 0;
			state.groupOffsetsNextToken = "";
			state.groupOffsetsState = "error";
		} else {
			state.groupOffsetsState = "ready";
		}
    state.groupOffsetsError = errorMessage(error);
    renderResourceTable();
  } finally {
    if (state.groupOffsetsAbort === abort) state.groupOffsetsAbort = null;
  }
}

function applyConsumerGroupDetail(target: ConsumerGroupRow, detail: ConsumerGroupRow): void {
  Object.assign(target, {
    group_id: detail.group_id,
    state: detail.state,
    protocol_type: detail.protocol_type,
    protocol: detail.protocol,
    members: detail.members,
    coordinator_id: detail.coordinator_id,
    coordinator_address: detail.coordinator_address,
    member_details: detail.member_details,
    members_truncated: detail.members_truncated,
  });
}

export function resetGroupOffsets(): void {
  state.groupOffsetsAbort?.abort();
  state.groupOffsetsAbort = null;
  state.selectedGroupOffsets = [];
  state.groupOffsetsTotal = 0;
  state.groupOffsetsNextToken = "";
  state.groupOffsetsTokens = [];
  state.groupOffsetsState = "idle";
  state.groupOffsetsError = "";
}

export async function refreshMessages(topic: string): Promise<void> {
  state.messagesAbort?.abort();
  const abort = new AbortController();
  state.messagesAbort = abort;
  const hasSnapshot = state.messages.length > 0;
  if (!hasSnapshot) state.messagesState = "loading";
  state.messagesError = "";
  renderResourceTable();
  try {
    const response = await loadMessages({
		...rawAvroReadParams(topic),
		...messageServerFilterParams(),
      topic,
      partition: state.messageReadPartition,
      start: state.messageReadStart,
      offset: state.messageReadOffset,
      timestamp: state.messageReadStart === "timestamp" ? new Date(state.messageReadTimestamp).toISOString() : undefined,
      limit: state.messageReadLimit,
      maxBytes: state.messageReadMaxBytes,
      decode: "base64",
      unmask: state.messageUnmask,
    }, abort.signal);
    if (abort.signal.aborted) return;
    state.messages = response.messages ?? [];
    state.messagesState = response.error_message ? "error" : "ready";
    state.messagesError = response.error_message ?? "";
    clearMessageAbort(abort);
    renderResourceTable();
  } catch (error) {
    if (isAbort(error)) return;
    if (!hasSnapshot) {
      state.messages = [];
      state.messagesState = "error";
    } else {
      state.messagesState = "ready";
    }
    state.messagesError = errorMessage(error);
    clearMessageAbort(abort);
    renderResourceTable();
  } finally {
    clearMessageAbort(abort);
  }
}

export function cancelMessageRead(): void {
  const abort = state.messagesAbort;
  if (!abort) return;
  abort.abort();
  state.messagesAbort = null;
  state.messageLiveTail = false;
  state.messageReadPaused = false;
  state.messagesState = state.messages.length > 0 ? "ready" : "idle";
  state.messagesError = "";
  renderResourceTable();
}

export function resetMessages(): void {
  state.messagesAbort?.abort();
  state.messagesAbort = null;
  state.messages = [];
  resetMessageDetail();
  state.messagesState = "idle";
  state.messagesError = "";
}

function isAbort(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

function clearMessageAbort(abort: AbortController): void {
  if (state.messagesAbort === abort) state.messagesAbort = null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
