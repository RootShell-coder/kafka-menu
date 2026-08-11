import { elements } from "./dom";
import { cancelMessageRead, refreshMessages, resetMessages } from "./resource-details";
import { setStatus } from "./render";
import { state } from "./state";
import { hasCapability } from "./access";
import { bindRawAvroControl, renderRawAvroControl } from "./message-raw-avro";
import { bindMessageServerFilters, renderMessageServerFilterControl } from "./message-server-filters";
import { browserLocalDateTime } from "./browser-time";

export function bindMessageReadControls(): void {
	bindRawAvroControl(() => { if (state.selectedMessageTopic) void refreshMessages(state.selectedMessageTopic); });
	bindMessageServerFilters(() => { if (state.selectedMessageTopic) void refreshMessages(state.selectedMessageTopic); });
  elements.messageReadStart.addEventListener("change", () => {
    state.messageReadStart = readStart();
    if (state.messageReadStart === "timestamp" && !state.messageReadTimestamp) state.messageReadTimestamp = browserLocalDateTime();
    state.messageLiveTail = false;
    state.messageReadPaused = false;
    renderMessageReadControls();
  });
  elements.messageReadTimestamp.addEventListener("input", () => {
    state.messageReadTimestamp = elements.messageReadTimestamp.value;
    renderMessageReadControls();
  });
  elements.messageReadLoad.addEventListener("click", () => void loadSelectedWindow());
  elements.messageReadCancel.addEventListener("click", cancelMessageRead);
  elements.messageLiveTail.addEventListener("click", () => void toggleLiveTail());
  elements.messageUnmask.addEventListener("click", () => void toggleUnmaskedData());
}

export function renderMessageReadControls(): void {
  elements.messageReadControls.hidden = false;
  elements.messageReadPartition.value = String(state.messageReadPartition);
  elements.messageReadStart.value = state.messageReadStart;
  elements.messageReadOffset.value = String(state.messageReadOffset);
  elements.messageReadTimestamp.value = state.messageReadTimestamp;
  elements.messageReadLimit.value = String(state.messageReadLimit);
  elements.messageReadMaxBytes.value = String(state.messageReadMaxBytes);
  elements.messageReadOffsetControl.hidden = state.messageReadStart !== "offset";
  elements.messageReadTimestampControl.hidden = state.messageReadStart !== "timestamp";
  elements.messageReadLoad.disabled = state.messageReadStart === "timestamp" && !state.messageReadTimestamp;
  elements.messageReadCancel.disabled = state.messagesAbort === null;
  elements.messageLiveTail.textContent = !state.messageLiveTail ? "Live tail" : state.messageReadPaused ? "Resume" : "Pause";
  elements.messageLiveTail.setAttribute("aria-pressed", String(state.messageLiveTail && !state.messageReadPaused));
  const canUnmask = hasCapability("message.unmask");
  elements.messageUnmask.hidden = !canUnmask;
  elements.messageUnmask.textContent = state.messageUnmask ? "Use masking" : "Show unmasked";
  elements.messageUnmask.classList.toggle("danger", !state.messageUnmask);
  elements.messageUnmask.setAttribute("aria-pressed", String(state.messageUnmask));
  renderRawAvroControl();
  renderMessageServerFilterControl();
}

async function toggleUnmaskedData(): Promise<void> {
  const topic = state.selectedMessageTopic;
  if (!topic || !hasCapability("message.unmask")) return;
  state.messageUnmask = !state.messageUnmask;
  resetMessages();
  renderMessageReadControls();
  await refreshMessages(topic);
}

async function loadSelectedWindow(): Promise<void> {
  const topic = state.selectedMessageTopic;
  if (!topic) return;
  state.messageReadPartition = boundedInteger(elements.messageReadPartition.value, 0, Number.MAX_SAFE_INTEGER, 0);
  state.messageReadStart = readStart();
  state.messageReadOffset = boundedInteger(elements.messageReadOffset.value, 0, Number.MAX_SAFE_INTEGER, 0);
  state.messageReadTimestamp = elements.messageReadTimestamp.value;
  state.messageReadLimit = boundedInteger(elements.messageReadLimit.value, 1, 500, 50);
  state.messageReadMaxBytes = boundedInteger(elements.messageReadMaxBytes.value, 1, 10 * 1024 * 1024, 1024 * 1024);
  if (state.messageReadStart === "timestamp" && !state.messageReadTimestamp) {
    setStatus("Select a timestamp before loading messages");
    return;
  }
  state.messageLiveTail = false;
  state.messageReadPaused = false;
  resetMessages();
  renderMessageReadControls();
  await refreshMessages(topic);
}

async function toggleLiveTail(): Promise<void> {
  const topic = state.selectedMessageTopic;
  if (!topic) return;
  if (!state.messageLiveTail) {
    state.messageReadPartition = boundedInteger(elements.messageReadPartition.value, 0, Number.MAX_SAFE_INTEGER, 0);
    state.messageReadLimit = boundedInteger(elements.messageReadLimit.value, 1, 500, 50);
    state.messageReadMaxBytes = boundedInteger(elements.messageReadMaxBytes.value, 1, 10 * 1024 * 1024, 1024 * 1024);
    state.messageLiveTail = true;
    state.messageReadPaused = false;
    state.messageReadStart = "latest";
    resetMessages();
  } else {
    state.messageReadPaused = !state.messageReadPaused;
    if (state.messageReadPaused) state.messagesAbort?.abort();
  }
  renderMessageReadControls();
  if (!state.messageReadPaused) await refreshMessages(topic);
}

function readStart(): "oldest" | "latest" | "offset" | "timestamp" {
  const value = elements.messageReadStart.value;
  return value === "latest" || value === "offset" || value === "timestamp" ? value : "oldest";
}

function boundedInteger(value: string, minimum: number, maximum: number, fallback: number): number {
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) ? Math.min(maximum, Math.max(minimum, parsed)) : fallback;
}
