import { loadBrokerFeatures, loadConsumerGroups } from "../api/client";
import { elements } from "./dom";
import { topicMessagesViewEvent, topicWorkspaceViewEvent } from "./events";
import { refreshMessagesScreen } from "./messages-screen-load";
import { refreshTopicDetail } from "./resource-details";
import { renderResourceTable } from "./render";
import { cancelScreenRequests } from "./request-lifecycle";
import { preserveConfirmedLag } from "./consumer-group-snapshot";
import { rescheduleSessionRefresh } from "./session-refresh-watcher";
import { state, type TopicWorkspaceView } from "./state";
import { clearServerTable, configureServerTable, resetCurrentTablePage, serverTableRequest } from "./table-view";

let refreshActiveScreen: (() => Promise<void>) | null = null;

export function bindTopicWorkspace(refresh: () => Promise<void>): void {
  refreshActiveScreen = refresh;
  window.addEventListener(topicWorkspaceViewEvent, (event) => {
    const view = (event as CustomEvent<TopicWorkspaceView>).detail;
    if (view) selectTopicWorkspaceView(view);
  });
  window.addEventListener(topicMessagesViewEvent, () => selectTopicWorkspaceView("messages"));
}

export function selectTopicWorkspaceView(view: TopicWorkspaceView): void {
  if (view !== "directory" && !state.selectedTopic) return;
  state.topicWorkspaceView = view;
  state.selectedMessageTopic = state.selectedTopic;
  state.filter = "";
  elements.topicFilter.value = "";
  elements.topicFilter.placeholder = view === "messages" ? "Filter messages" : view === "consumer-groups" ? "Filter consumer groups" : "Filter topics";
  elements.topicFilter.setAttribute("aria-label", elements.topicFilter.placeholder);
  cancelScreenRequests();
  clearServerTable("topics");
  resetCurrentTablePage();
  void refreshActiveScreen?.().finally(rescheduleSessionRefresh);
}

export async function refreshTopicWorkspaceSubresource(): Promise<boolean> {
  const topic = state.selectedTopic;
  switch (state.topicWorkspaceView) {
    case "directory":
      return false;
    case "messages":
      if (topic) state.selectedMessageTopic = topic;
      await refreshMessagesScreen();
      return true;
    case "consumer-groups":
      await refreshTopicConsumerGroups();
      return true;
    default:
      if (topic) await refreshTopicDetail(topic);
      return true;
  }
}

async function refreshTopicConsumerGroups(): Promise<void> {
  const topic = state.selectedTopic;
  if (!topic) return;
  state.topicConsumerGroupsAbort?.abort();
  const abort = new AbortController();
  state.topicConsumerGroupsAbort = abort;
  state.topicConsumerGroupsState = state.topicConsumerGroups.length ? "ready" : "loading";
  state.topicConsumerGroupsError = "";
  renderResourceTable();
  try {
    const page = serverTableRequest("topics");
    const [groups, features] = await Promise.all([
      loadConsumerGroups({ ...page, filter: state.filter, topic }, abort.signal),
      loadBrokerFeatures(abort.signal),
    ]);
    if (abort.signal.aborted || state.selectedTopic !== topic || state.topicWorkspaceView !== "consumer-groups") return;
    const incoming = groups.groups ?? [];
    preserveConfirmedLag(state.topicConsumerGroups, incoming);
    state.topicConsumerGroups = incoming;
    state.topicConsumerGroupsState = groups.error_message ? "error" : "ready";
    state.topicConsumerGroupsError = groups.error_message ?? "";
    state.consumerGroupLagError = groups.lag_error ?? "";
    state.clusterFeatures = features.features ?? [];
    configureServerTable(groups.total ?? 0, groups.next_page_token ?? "", ["group", "state", "protocol", "protocol", "members", ""], () => void refreshTopicConsumerGroups(), undefined, "topics");
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") return;
    state.topicConsumerGroupsState = "error";
    state.topicConsumerGroupsError = error instanceof Error ? error.message : String(error);
  } finally {
    if (state.topicConsumerGroupsAbort === abort) state.topicConsumerGroupsAbort = null;
    renderResourceTable();
  }
}
