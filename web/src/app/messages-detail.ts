import { loadMessages } from "../api/client";
import type { MessageRow } from "../api/types";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { rawAvroReadParams } from "./message-raw-avro";
import { messageServerFilterParams } from "./message-server-filters";

const DETAIL_MAX_BYTES = 10 * 1024 * 1024;

export async function selectMessage(message: MessageRow, expandedField: "key" | "value" | null = null): Promise<void> {
  const sameMessage = state.selectedMessagePartition === message.partition && state.selectedMessageOffset === message.offset;
  if (expandedField && sameMessage && state.selectedMessageExpandedField === expandedField) {
    state.selectedMessageExpandedField = null;
    renderResourceTable(true);
    return;
  }
  const alreadyLoaded = sameMessage && state.selectedMessage !== null;
  state.selectedMessageExpandedField = expandedField;
  if (alreadyLoaded) {
    renderResourceTable(true);
    return;
  }
  state.messageDetailAbort?.abort();
  const abort = new AbortController();
  state.messageDetailAbort = abort;
  state.selectedMessagePartition = message.partition;
  state.selectedMessageOffset = message.offset;
  state.selectedMessage = null;
  state.messageDetailState = "loading";
  state.messageDetailError = "";
  renderResourceTable(true);
  try {
    const response = await loadMessages({
		...rawAvroReadParams(message.topic),
		...messageServerFilterParams(),
      topic: message.topic,
      partition: message.partition,
      offset: message.offset,
      limit: 1,
      maxBytes: DETAIL_MAX_BYTES,
      decode: "base64",
      unmask: state.messageUnmask,
    }, abort.signal);
    if (abort.signal.aborted) return;
    if (response.error_message) throw new Error(response.error_message);
    const selected = response.messages?.find((item) => item.partition === message.partition && item.offset === message.offset);
    if (!selected) throw new Error("The selected message is no longer available at this offset");
    state.selectedMessage = selected;
    state.messageDetailState = "ready";
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.selectedMessage = null;
    state.messageDetailState = "error";
    state.messageDetailError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.messageDetailAbort === abort) state.messageDetailAbort = null;
    renderResourceTable(true);
  }
}

export function resetMessageDetail(): void {
  state.messageDetailAbort?.abort();
  state.messageDetailAbort = null;
  state.selectedMessagePartition = null;
  state.selectedMessageOffset = null;
  state.selectedMessageExpandedField = null;
  state.selectedMessage = null;
  state.messageDetailState = "idle";
  state.messageDetailError = "";
}
