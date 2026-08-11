import { bindApplicationEvents } from "./application-event-bindings";
import { bindAuthenticationControls } from "./auth-bindings";
import { bindBrokerConfigEditor } from "./broker-config-bindings";
import { bindClusterOperationDialogs } from "./cluster-operation-bindings";
import { bindCommandPalette } from "./command-palette";
import { bindDialogAccessibility } from "./dialog-accessibility";
import { bindFilterControls } from "./filter-bindings";
import { bindGovernanceOperationDialogs } from "./governance-operation-bindings";
import { bindMessageSelectors } from "./message-selector-bindings";
import { bindSavedTableViews } from "./saved-table-views";
import { bindSelectionEvents } from "./selection-event-bindings";
import { bindSessionRefreshWatcher } from "./session-refresh-watcher";
import { bindShellControls } from "./shell";
import { bindSystemEditors } from "./system-editor-bindings";
import { bindTableViewControls } from "./table-view";
import { bindTopicOperationDialogs } from "./topic-operation-bindings";
import { bindTopicWorkspace } from "./topic-workspace-load";

export function bindClientApplication(
  refreshShell: () => Promise<void>,
  refreshActiveScreen: () => Promise<void>,
  renderBackgroundData: () => void,
): void {
  bindShellControls();
  bindDialogAccessibility();
  bindCommandPalette();
  bindTableViewControls();
  bindBrokerConfigEditor();
  bindTopicOperationDialogs();
  bindGovernanceOperationDialogs();
  bindClusterOperationDialogs();
  bindSystemEditors();
  bindMessageSelectors();
  bindAuthenticationControls(refreshShell);
  bindFilterControls(refreshActiveScreen);
  bindSavedTableViews(refreshActiveScreen);
  bindSelectionEvents();
  bindTopicWorkspace(refreshActiveScreen);
  bindSessionRefreshWatcher(refreshActiveScreen, renderBackgroundData);
  bindApplicationEvents(refreshShell);
}
