import { openRootSmokePage } from "./focused-smoke-shell.mjs";
import { checkSchemaRegistrySummary } from "./schema-registry-summary-fixture.mjs";

const expectedSubject = process.env.KAFKAMENU_SMOKE_SCHEMA_SUBJECT ?? "";
const { browser, page, openScreen } = await openRootSmokePage();
try {
  const result = await checkSchemaRegistrySummary(page, openScreen, expectedSubject);
  if (result.skipped || !result.versionHistory || !result.canonicalHighlight || !result.sideBySide || !result.unifiedDiff || !result.viewPreferenceSaved || !result.idLookup || !result.reverseNavigation || !result.editorJSONHighlight || !result.editorProtoHighlight || !result.referenceForm || !result.previewGated || !result.advancedFields || !result.watcherTargetedRefresh || !result.draftPreserved || !result.concurrentDiff || !result.compatibilityPreviewGated || !result.compatibilityMutation || !result.inheritanceOption || !result.deletePreviewGated || !result.deleteMutation || !result.sessionDraftCleared) {
    throw new Error(`Schema Registry workspace check failed: ${JSON.stringify(result)}`);
  }
  console.log(JSON.stringify(result));
} finally {
  await browser.close();
}
