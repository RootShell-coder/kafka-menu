import { loadBrokerFeatures, loadTopics } from "../api/client";
import { refreshMessages, resetMessages } from "./resource-details";
import { renderResourceTable } from "./render";
import { state } from "./state";

const TOPIC_SELECTOR_LIMIT = 500;

export async function refreshMessagesScreen(): Promise<void> {
  const [topics, features] = await Promise.all([
    loadTopics({ pageSize: TOPIC_SELECTOR_LIMIT, pageToken: "", filter: "", sort: "name", order: "asc" }),
    loadBrokerFeatures(),
  ]);
  if (!state.data) return;
  state.data.topics = topics.topics ?? [];
  state.clusterFeatures = features.features ?? [];
  if (!state.data.topics.some((topic) => topic.name === state.selectedMessageTopic)) {
    resetMessages();
    state.selectedMessageTopic = state.data.topics[0]?.name ?? null;
  }
  if (state.selectedMessageTopic) {
    if ((state.messageLiveTail && state.messageReadPaused) || (state.messageReadStart === "timestamp" && !state.messageReadTimestamp)) {
      renderResourceTable();
      return;
    }
    await refreshMessages(state.selectedMessageTopic);
    return;
  }
  state.messages = [];
  state.messagesState = topics.error_message ? "error" : "ready";
  state.messagesError = topics.error_message ?? "";
  renderResourceTable();
}
