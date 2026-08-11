import { elements } from "./dom";
import { navigateToScreen } from "./routing";
import { state } from "./state";
import type { ScreenKey } from "./state";

export function openKafkaTopic(topic: string): void {
  const name = topic.trim();
  if (!name) return;
  state.selectedTopic = name;
  state.selectedMessageTopic = name;
  state.topicWorkspaceView = "overview";
  state.filter = "";
  elements.topicFilter.value = "";
  navigateToScreen("topics");
  window.dispatchEvent(new PopStateEvent("popstate"));
}

export function openResourceSearch(screen: ScreenKey, query: string): void {
  const filter = query.trim().toLowerCase();
  navigateToScreen(screen);
  window.dispatchEvent(new PopStateEvent("popstate"));
  state.filter = filter;
  elements.topicFilter.value = filter;
}

export function schemaTopicName(subject: string): string {
  return subject.replace(/-(key|value)$/i, "");
}
