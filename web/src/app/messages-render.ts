import type { MessageRow } from "../api/types";
import { elements } from "./dom";
import { appendMessagePayload } from "./message-payload-render";
import { renderMessageReadControls } from "./message-read-controls";
import { displayModeLabel, nextInlineDisplayMode, setMessageDisplayMode } from "./message-display-preferences";
import { selectMessage } from "./messages-detail";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { bindSelectableRow, escapeHTML, formatRowCount, statusBadge } from "./utils";
import { messageMatchesLocalSearch } from "./message-local-filter";
import { appendMessageVirtualSpacer, virtualMessageRows } from "./message-table-virtualization";

type TableHeaderRenderer = (labels: string[]) => void;
type DetailAppender = (label: string, value: string) => void;

export function renderMessages(renderTableHeader: TableHeaderRenderer, appendDetail: DetailAppender): void {
  renderMessageTopicSelector();
  renderMessageReadControls();
  const rows = state.messages.filter((message) => messageMatchesLocalSearch(message, state.filter));

  elements.topicCount.textContent = formatRowCount(rows.length);
  elements.topicsBody.replaceChildren();
  renderTableHeader(["Partition", "Offset", "Timestamp", "Key", "Value", "Headers", "Truncated"]);

  if (state.messagesState === "loading") return renderEmpty("Loading", appendDetail);
  if (state.messagesState === "error") return renderEmpty(state.messagesError, appendDetail);
  if (rows.length === 0) return renderEmpty("No messages", appendDetail);

  const window = virtualMessageRows(rows, () => renderResourceTable(true));
  appendMessageVirtualSpacer(elements.topicsBody, window.top);
  for (const message of window.rows) appendMessageRow(message);
  appendMessageVirtualSpacer(elements.topicsBody, window.bottom);
  renderMessageDetails(state.selectedMessage, appendDetail);
}

function appendMessageRow(message: MessageRow): void {
  const row = document.createElement("tr");
  const selected = message.partition === state.selectedMessagePartition && message.offset === state.selectedMessageOffset;
  if (selected) row.className = "selected";
  row.innerHTML = `
    <td>${message.partition}</td>
    <td>${message.offset}</td>
    <td>${escapeHTML(formatTimestamp(message.timestamp))}</td>
    <td><button type="button" class="message-field-button" data-message-field="key">${escapeHTML(payloadSize(isPresent(message.key_present, message.key_base64), payloadByteSize(message.key_size, message.key_base64)))}</button></td>
    <td><button type="button" class="message-field-button" data-message-field="value">${escapeHTML(payloadSize(isPresent(message.value_present, message.value_base64), payloadByteSize(message.value_size, message.value_base64), true))}</button></td>
    <td>${message.headers?.length ?? 0}</td>
    <td>${message.truncated ? statusBadge("Truncated", "warning") : "-"}</td>`;
  bindSelectableRow(row, selected, () => void selectMessage(message));
  for (const field of ["key", "value"] as const) {
    row.querySelector<HTMLButtonElement>(`[data-message-field="${field}"]`)?.addEventListener("click", (event) => {
      event.stopPropagation();
      void selectMessage(message, field);
    });
  }
  elements.topicsBody.append(row);
  if (selected && state.selectedMessageExpandedField) appendExpandedPayload(message, state.selectedMessageExpandedField);
}

function appendExpandedPayload(listMessage: MessageRow, field: "key" | "value"): void {
  const message = state.selectedMessage ?? listMessage;
  const row = document.createElement("tr");
  row.className = "message-expanded-row";
  const cell = document.createElement("td");
  cell.colSpan = 7;
  const heading = document.createElement("button");
  heading.type = "button";
  heading.className = "message-expanded-heading";
  const mode = field === "key" ? state.messageKeyDisplayMode : state.messageValueDisplayMode;
  heading.textContent = `${field === "key" ? "Key" : "Value"} · partition ${message.partition}, offset ${message.offset} · ${displayModeLabel(mode)}`;
  heading.title = "Switch format: Text, Base64, Pretty JSON";
  heading.addEventListener("click", () => {
    setMessageDisplayMode(field, nextInlineDisplayMode(mode));
    renderResourceTable(true);
  });
  const payload = document.createElement("dl");
  payload.className = "message-inline-payload";
  const isKey = field === "key";
  appendMessagePayload(payload, isKey ? "Key" : "Value", {
    base64: isKey ? message.key_base64 : message.value_base64,
    decodedJSON: isKey ? message.key_text : message.value_text,
    decodeError: isKey ? message.key_decode_error : message.value_decode_error,
    present: isPresent(isKey ? message.key_present : message.value_present, isKey ? message.key_base64 : message.value_base64),
    size: payloadByteSize(isKey ? message.key_size : message.value_size, isKey ? message.key_base64 : message.value_base64),
    truncated: message.truncated,
    masked: isKey ? message.key_masked : message.value_masked,
  }, mode);
  cell.append(heading, payload);
  row.append(cell);
  elements.topicsBody.append(row);
}

function renderEmpty(message: string, appendDetail: DetailAppender): void {
  const row = document.createElement("tr");
  row.innerHTML = `<td colspan="7" class="empty-cell">${escapeHTML(message)}</td>`;
  elements.topicsBody.append(row);
  renderMessageDetails(null, appendDetail);
}

function renderMessageDetails(message: MessageRow | null, appendDetail: DetailAppender): void {
  elements.detailsList.replaceChildren();
  appendDetail("Topic", state.selectedMessageTopic || "-");
  if (!message) {
    if (state.messageDetailState === "loading") appendDetail("State", "Loading selected message");
    else if (state.messageDetailState === "error") appendDetail("Error", state.messageDetailError);
    else appendDetail("State", "Select a message row to read its content");
    return;
  }
  appendDetail("Partition", String(message.partition));
  appendDetail("Offset", String(message.offset));
  appendDetail("Timestamp", formatTimestamp(message.timestamp));
  appendDetail("Timestamp type", message.timestamp_type || "unavailable");
  appendDetail("Compression", message.compression || "unknown");
  const keyPresent = isPresent(message.key_present, message.key_base64);
  const valuePresent = isPresent(message.value_present, message.value_base64);
  const keySize = payloadByteSize(message.key_size, message.key_base64);
  const valueSize = payloadByteSize(message.value_size, message.value_base64);
  appendDetail("Key bytes", payloadSize(keyPresent, keySize));
  appendDetail("Value bytes", payloadSize(valuePresent, valueSize, true));
  if (message.key_masked) appendDetail("Key masked", "Yes");
  if (message.value_masked) appendDetail("Value masked", "Yes");
  appendDetail("Key encoding", payloadEncoding(message.key_encoding_hint, message.key_schema_id, message.key_schema_type, message.key_schema_versions));
  appendDetail("Value encoding", payloadEncoding(message.value_encoding_hint, message.value_schema_id, message.value_schema_type, message.value_schema_versions));
  if (message.key_schema_lookup_error) appendDetail("Key schema lookup", message.key_schema_lookup_error);
  if (message.value_schema_lookup_error) appendDetail("Value schema lookup", message.value_schema_lookup_error);
  appendMessagePayload(elements.detailsList, "Key", {
    base64: message.key_base64, decodedJSON: message.key_text, decodeError: message.key_decode_error, present: keyPresent, size: keySize, truncated: message.truncated, masked: message.key_masked,
  }, "base64");
  appendMessagePayload(elements.detailsList, "Value", {
    base64: message.value_base64, decodedJSON: message.value_text, decodeError: message.value_decode_error, present: valuePresent, size: valueSize, truncated: message.truncated, masked: message.value_masked,
  }, "base64");
  appendDetail("Headers", String(message.headers?.length ?? 0));
  for (const header of (message.headers ?? []).slice(0, 20)) {
    appendMessagePayload(elements.detailsList, `Header ${header.key}`, {
      base64: header.value_base64,
      present: isPresent(header.value_present, header.value_base64),
      size: payloadByteSize(header.value_size, header.value_base64),
    }, "base64");
  }
  if ((message.headers?.length ?? 0) > 20) appendDetail("Headers", "Showing the first 20 decoded headers");
  appendDetail("Truncated", message.truncated ? "Yes" : "No");
}

function renderMessageTopicSelector(): void {
  elements.resourceSelect.hidden = false;
  elements.messageKeyModeControl.hidden = false;
  elements.messageValueModeControl.hidden = false;
  elements.messageKeyMode.value = state.messageKeyDisplayMode;
  elements.messageValueMode.value = state.messageValueDisplayMode;
  elements.resourceSelect.replaceChildren();
  for (const topic of state.data?.topics ?? []) {
    const option = document.createElement("option");
    option.value = topic.name;
    option.textContent = topic.name;
    option.selected = topic.name === state.selectedMessageTopic;
    elements.resourceSelect.append(option);
  }
}

function payloadSize(present: boolean, size: number, tombstone = false): string {
  if (!present) return tombstone ? "null / tombstone" : "null";
  return `${size.toLocaleString()} byte${size === 1 ? "" : "s"}`;
}

function payloadEncoding(hint: string | undefined, schemaID: number | undefined, schemaType?: string, versions: { subject: string; version: number }[] = []): string {
  const encoding = hint || "unknown";
  if (schemaID === undefined) return encoding;
  const associations = versions.map((item) => `${item.subject} v${item.version}`).join(", ");
  return [encoding, schemaType, `schema ID ${schemaID}`, associations].filter(Boolean).join("; ");
}

function isPresent(present: boolean | undefined, base64: string | undefined): boolean {
  return present ?? base64 !== undefined;
}

function payloadByteSize(size: number | undefined, base64: string | undefined): number {
  if (size !== undefined) return size;
  if (!base64) return 0;
  const padding = base64.endsWith("==") ? 2 : base64.endsWith("=") ? 1 : 0;
  return Math.max(0, Math.floor((base64.length * 3) / 4) - padding);
}

function formatTimestamp(value: string): string {
  return value ? new Date(value).toLocaleString() : "-";
}
