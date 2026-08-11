import { loadKafkaConnectorTopics } from "../api/client";
import { openKafkaTopic } from "./resource-navigation";
import { setStatus } from "./render";
import { state } from "./state";

export async function openSelectedConnectorTopics(): Promise<void> {
  const connector = state.selectedConnectorName;
  if (!connector) return;
  try {
    setStatus(`Loading topics for connector ${connector}`);
    const response = await loadKafkaConnectorTopics(connector);
    if (!response.topics.length) { setStatus(`Connector ${connector} reports no topics`); return; }
    if (response.topics.length === 1) { openKafkaTopic(response.topics[0]); return; }
    showTopicChoice(connector, response.topics);
  } catch (error) {
    setStatus(error instanceof Error ? error.message : String(error));
  }
}

function showTopicChoice(connector: string, topics: string[]): void {
  const dialog = document.createElement("dialog");
  dialog.className = "editor-dialog connector-topics-dialog";
  const form = document.createElement("form");
  form.method = "dialog"; form.className = "editor-form";
  const heading = document.createElement("h2"); heading.textContent = `Topics used by ${connector}`;
  const list = document.createElement("div"); list.className = "connector-topic-choices";
  for (const topic of topics) {
    const button = document.createElement("button"); button.type = "button"; button.textContent = topic;
    button.addEventListener("click", () => { dialog.close(); openKafkaTopic(topic); }); list.append(button);
  }
  const actions = document.createElement("div"); actions.className = "dialog-actions";
  const close = document.createElement("button"); close.type = "button"; close.textContent = "Close"; close.addEventListener("click", () => dialog.close());
  actions.append(close); form.append(heading, list, actions); dialog.append(form); document.body.append(dialog);
  dialog.addEventListener("close", () => dialog.remove()); dialog.showModal();
}
