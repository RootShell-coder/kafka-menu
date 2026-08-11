import { refreshBrokerConfigs } from "./brokers-load";
import { elements } from "./dom";
import { renderResourceTable } from "./render";
import { state } from "./state";
import { resetCurrentTablePage } from "./table-view";

const SERVER_FILTERED_SCREENS = new Set(["consumer-groups", "topics", "overview", "acls", "quotas", "scram", "reassignments", "operations", "audit", "schema-registry", "ksql", "kafka-connect"]);

export function bindFilterControls(refreshActiveScreen: () => Promise<void>): void {
  let brokerTimer: number | undefined;
  let resourceTimer: number | undefined;
  elements.topicFilter.addEventListener("input", () => {
    state.filter = elements.topicFilter.value.trim().toLowerCase();
    resetCurrentTablePage();
    if (state.activeScreen === "brokers" && state.brokerView === "configs") {
      window.clearTimeout(brokerTimer);
      brokerTimer = window.setTimeout(() => void refreshBrokerConfigs(), 250);
    } else if (SERVER_FILTERED_SCREENS.has(state.activeScreen) || (state.activeScreen === "users" && state.usersView === "users")) {
      window.clearTimeout(resourceTimer);
      resourceTimer = window.setTimeout(() => void refreshActiveScreen(), 250);
    } else {
      renderResourceTable();
    }
  });
  elements.refreshButton.addEventListener("click", () => void refreshActiveScreen());
}
