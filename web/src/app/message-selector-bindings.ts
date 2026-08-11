import { elements } from "./dom";
import { dispatchMessageTopicSelect } from "./events";
import type { MessageDisplayMode } from "../api/types";
import { resetMessages } from "./resource-details";
import { renderResourceTable } from "./render";
import { bindMessageReadControls } from "./message-read-controls";
import { restoreMessageDisplayPreferences, setMessageDisplayMode } from "./message-display-preferences";
import { state } from "./state";

export function bindMessageSelectors(): void {
  restoreMessageDisplayPreferences();
  bindMessageReadControls();
  elements.resourceSelect.addEventListener("change", () => {
    const topic = elements.resourceSelect.value;
    if (topic) {
      if (topic !== state.selectedMessageTopic) {
        state.messageUnmask = false;
        resetMessages();
      }
      state.selectedMessageTopic = topic;
      if (state.activeScreen === "topics") state.selectedTopic = topic;
      dispatchMessageTopicSelect(topic);
    }
  });
  elements.messageKeyMode.addEventListener("change", () => {
    setMessageDisplayMode("key", elements.messageKeyMode.value as MessageDisplayMode);
    renderResourceTable(true);
  });
  elements.messageValueMode.addEventListener("change", () => {
    setMessageDisplayMode("value", elements.messageValueMode.value as MessageDisplayMode);
    renderResourceTable(true);
  });
}
