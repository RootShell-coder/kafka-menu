import { loadSchemaSubjects, previewProduceMessages, produceMessage, produceMessageBatch } from "../api/client";
import type { ProduceMessageRequest, ProducePreviewResponse, ProduceSchemaSelection } from "../api/types";
import { hasCapability } from "./access";
import { browserLocalDateTime } from "./browser-time";
import { elements } from "./dom";
import { buildBatchProduceRequests, buildSingleProduceRequest, produceRequestSummary, type ProduceEncoding } from "./message-produce-input";
import { refreshProduceTemplates } from "./message-produce-templates";
import { requestMutationRefresh } from "./session-refresh-watcher";
import { state } from "./state";

let applyIdempotencyKey = "";
let preparedMessages: ProduceMessageRequest[] | null = null;
let previewResult: ProducePreviewResponse | null = null;

export function showMessageProduceDialog(): void {
  const topic = state.selectedMessageTopic;
  if (!topic) return;
  elements.messageProduceTopic.value = topic;
  elements.messageProduceMode.value = "single"; elements.messageProduceEncoding.value = "utf8";
  elements.messageProducePartition.value = ""; elements.messageProduceTimestamp.value = browserLocalDateTime(); elements.messageProduceKey.value = ""; elements.messageProduceValue.value = "";
  elements.messageProduceHeaders.value = ""; elements.messageProduceBatch.value = ""; elements.messageProduceConfirm.value = "";
  elements.messageProduceKeySubject.value = ""; elements.messageProduceKeyVersion.value = "";
  elements.messageProduceValueSubject.value = ""; elements.messageProduceValueVersion.value = "";
  elements.messageProduceTemplateName.value = ""; elements.messageProduceError.textContent = "";
  refreshProduceTemplates(); updateMessageProduceMode(); void loadProduceSubjects();
  elements.messageProduceDialog.showModal();
}

export function closeMessageProduceDialog(): void { elements.messageProduceDialog.close(); }

export function updateMessageProduceMode(): void {
  const batch = elements.messageProduceMode.value === "batch";
  elements.messageProduceSingleFields.hidden = batch;
  elements.messageProducePartitionField.hidden = batch;
  elements.messageProduceTimestampField.hidden = batch;
  elements.messageProduceBatchField.hidden = !batch;
  invalidateMessageProducePreview();
}

export function invalidateMessageProducePreview(): void {
  preparedMessages = null; previewResult = null; applyIdempotencyKey = "";
  elements.messageProduceSubmit.disabled = true;
  elements.messageProduceError.textContent = "";
  renderContext();
}

export function updateMessageProduceConfirmation(): void {
  elements.messageProduceSubmit.disabled = !preparedMessages || elements.messageProduceConfirm.value !== state.selectedMessageTopic;
}

export async function previewMessageProduce(): Promise<boolean> {
  elements.messageProduceError.textContent = "";
  try {
    const messages = currentRequests();
    const schemas = selectedSchemas();
    previewResult = await previewProduceMessages(messages, schemas.key, schemas.value);
    preparedMessages = previewResult.messages;
    applyIdempotencyKey = idempotencyKey();
    renderContext(); updateMessageProduceConfirmation();
    elements.messageProduceError.textContent = `Preview valid for ${preparedMessages.length} record${preparedMessages.length === 1 ? "" : "s"}`;
    return true;
  } catch (error) {
    preparedMessages = null; previewResult = null; updateMessageProduceConfirmation();
    elements.messageProduceError.textContent = error instanceof Error ? error.message : String(error);
    return false;
  }
}

export async function submitMessageProduce(): Promise<boolean> {
  const topic = state.selectedMessageTopic;
  if (!topic || !preparedMessages) return showSubmitError("Run a successful preview before producing");
  if (elements.messageProduceConfirm.value !== topic) return showSubmitError("Type the exact topic name to confirm production");
  elements.messageProduceError.textContent = "";
  try {
    if (preparedMessages.length > 1 || elements.messageProduceMode.value === "batch") {
      const response = await produceMessageBatch(preparedMessages, applyIdempotencyKey);
      if (response.result.status !== "succeeded") throw new Error(operationMessage(response.result));
      elements.messageProduceError.textContent = response.result.duplicate ? `Produce operation already submitted: ${response.result.operation_id}` : `Produced ${response.messages.length} records: ${response.messages.map((item) => `p${item.partition}@${item.offset}`).join(", ")}`;
      if (response.result.operation_id) elements.statusText.textContent = `Produce operation ${response.result.operation_id}: ${response.result.status}`;
    } else {
      const response = await produceMessage(preparedMessages[0], applyIdempotencyKey);
      if (response.result.status !== "succeeded") throw new Error(operationMessage(response.result));
      elements.messageProduceError.textContent = response.result.duplicate ? `Produce operation already submitted: ${response.result.operation_id}` : `Produced to partition ${response.partition} at offset ${response.offset}`;
      if (response.result.operation_id) elements.statusText.textContent = `Produce operation ${response.result.operation_id}: ${response.result.status}`;
    }
    requestMutationRefresh(); return true;
  } catch (error) {
    elements.messageProduceError.textContent = error instanceof Error ? error.message : String(error); return false;
  }
}

function currentRequests(): ProduceMessageRequest[] {
  const topic = state.selectedMessageTopic;
  if (!topic) throw new Error("Topic is not selected");
  const encoding = elements.messageProduceEncoding.value as ProduceEncoding;
  if (elements.messageProduceMode.value === "batch") return buildBatchProduceRequests(topic, encoding, elements.messageProduceBatch.value);
  return [buildSingleProduceRequest(topic, encoding, {
    key: elements.messageProduceKey.value, value: elements.messageProduceValue.value,
    headers: elements.messageProduceHeaders.value, partition: elements.messageProducePartition.value,
    timestamp: elements.messageProduceTimestamp.value,
  })];
}

function selectedSchemas(): { key?: ProduceSchemaSelection; value?: ProduceSchemaSelection } {
  return {
    key: schemaSelection("Key", elements.messageProduceKeySubject.value, elements.messageProduceKeyVersion.value),
    value: schemaSelection("Value", elements.messageProduceValueSubject.value, elements.messageProduceValueVersion.value),
  };
}

function schemaSelection(label: string, subjectValue: string, versionValue: string): ProduceSchemaSelection | undefined {
  const subject = subjectValue.trim(); const versionText = versionValue.trim();
  if (!subject && !versionText) return undefined;
  const version = Number(versionText);
  if (!subject || !Number.isInteger(version) || version < 1) throw new Error(`${label} schema requires a subject and positive version`);
  return { subject, version };
}

function renderContext(): void {
  elements.messageProduceContext.replaceChildren();
  detail("Cluster", state.data?.active_cluster.name ?? "-"); detail("Topic", state.selectedMessageTopic ?? "-");
  detail("Mode", elements.messageProduceMode.value === "batch" ? "Bounded batch (maximum 100 records)" : "Single record");
  detail("Encoding", elements.messageProduceEncoding.selectedOptions[0]?.textContent ?? elements.messageProduceEncoding.value);
  detail("Capability", hasCapability("message.produce") ? "Allowed" : "Denied");
  detail("Cluster policy", state.data?.active_cluster.readonly ? "Read only" : "Writable");
  try { currentRequests().forEach((message, index) => detail(`Record ${index + 1}`, produceRequestSummary(message))); }
  catch { detail("Request", "Incomplete record fields"); }
  if (previewResult) previewResult.records.forEach((record, index) => detail(`Validated ${index + 1}`, `key ${record.key_bytes} B; value ${record.value_bytes} B; schemas ${record.key_schema_id ?? "-"}/${record.value_schema_id ?? "-"}`));
  else detail("Preview", "Required after every field change");
  detail("Consequence", "Records become visible to Kafka consumers and cannot be rolled back");
}

async function loadProduceSubjects(): Promise<void> {
  try {
    const response = await loadSchemaSubjects({ pageSize: 100, pageToken: "", filter: "", sort: "name", order: "asc" });
    elements.messageProduceSubjects.replaceChildren(...response.subjects.map((subject) => new Option(subject.name, subject.name)));
  } catch { elements.messageProduceSubjects.replaceChildren(); }
}

function showSubmitError(message: string): false { elements.messageProduceError.textContent = message; return false; }
function operationMessage(result: { status: string; targets: { error?: { message: string } }[] }): string { return result.targets.find((target) => target.error)?.error?.message ?? `Kafka operation status: ${result.status}`; }
function idempotencyKey(): string { return globalThis.crypto?.randomUUID?.() ?? `web-${Date.now()}-${Math.random().toString(16).slice(2)}`; }
function detail(label: string, value: string): void { const dt = document.createElement("dt"); dt.textContent = label; const dd = document.createElement("dd"); dd.textContent = value; elements.messageProduceContext.append(dt, dd); }
