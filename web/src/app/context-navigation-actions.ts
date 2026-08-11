import { elements } from "./dom";
import { openSelectedConnectorTopics } from "./kafka-connect-topics-dialog";
import { openKafkaTopic, openResourceSearch, schemaTopicName } from "./resource-navigation";
import { state } from "./state";

type AppendAction = (label: string, handler: () => void, variant?: string, disabled?: boolean) => void;

export function appendTopicContextActions(append: AppendAction): void {
  const topic = state.selectedTopic;
  if (!topic) return;
  append("Schemas", () => openResourceSearch("schema-registry", topic));
  append("Connectors", () => openResourceSearch("kafka-connect", topic));
  append("ksqlDB", () => openResourceSearch("ksql", topic));
}

export function appendSchemaContextActions(append: AppendAction): void {
  const subject = state.selectedSchemaSubject;
  if (subject) append("Kafka topic", () => openKafkaTopic(schemaTopicName(subject)));
}

export function appendKSQLContextActions(append: AppendAction): void {
  const object = state.ksqlObjects.find((item) => item.name === state.selectedKSQLObjectName);
  if (object?.topic) append("Kafka topic", () => openKafkaTopic(object.topic!));
}

export function appendConnectorContextActions(append: AppendAction): void {
  append("Related topics", () => void openSelectedConnectorTopics(), "", !state.selectedConnectorName);
}

export function appendConsumerGroupTopicSelector(): void {
  const topics = [...new Set(state.selectedGroupOffsets.map((offset) => offset.topic))].sort();
  if (!topics.length) return;
  if (topics.length === 1) {
    const button = document.createElement("button"); button.type = "button"; button.className = "action-button"; button.textContent = "Kafka topic";
    button.addEventListener("click", () => openKafkaTopic(topics[0])); elements.screenActions.append(button); return;
  }
  const label = document.createElement("label"); label.className = "ksql-endpoint-selector"; label.append("Topic");
  const select = document.createElement("select"); select.setAttribute("aria-label", "Consumer group topic"); select.add(new Option("Open topic…", ""));
  for (const topic of topics) select.add(new Option(topic, topic));
  select.addEventListener("change", () => { if (select.value) openKafkaTopic(select.value); }); label.append(select); elements.screenActions.append(label);
}
