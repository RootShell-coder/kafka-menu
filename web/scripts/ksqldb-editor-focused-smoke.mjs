import { mkdir } from "node:fs/promises";
import { checkKSQLDBEditor } from "./ksqldb-editor-smoke.mjs";
import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const outputDir = process.env.KAFKAMENU_SMOKE_OUTPUT_DIR ?? "/tmp/kafkamenu-ksqldb-smoke";
await mkdir(outputDir, { recursive: true });
const { browser, page, openScreen } = await openRootSmokePage();
try {
  const result = await checkKSQLDBEditor(page, openScreen, outputDir);
  if (!result.commonStyle || !result.editorVisible || !result.lineNumbersVisible || result.highlightedKeywords < 3 || !result.formatVisible || !result.twoTabs || !result.unsavedMarker || !result.restoredTabs || !result.revisionHistory || !result.keyboardNewTab || !result.clusterScopedStorage || !result.operationControls || !result.granularPermissions || !result.historyOptInDefaultOff || !result.optInHistoryRecorded || !Object.values(result.pullResult ?? {}).every(Boolean) || !Object.values(result.pushResult ?? {}).every(Boolean) || !Object.values(result.createWizard ?? {}).every(Boolean) || !Object.values(result.endpointIsolation ?? {}).every(Boolean) || !result.statementPreview || !result.topicNavigation?.ok) {
    throw new Error(`ksqlDB multi-tab workspace check failed: ${JSON.stringify(result)}`);
  }
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
