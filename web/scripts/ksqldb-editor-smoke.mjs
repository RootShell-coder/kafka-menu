import path from "node:path";
import { checkKSQLDBPullResult, checkKSQLDBPushResult } from "./ksqldb-query-result-fixture.mjs";
import { checkKSQLDBCreateWizard } from "./ksqldb-create-wizard-smoke.mjs";
import { checkKSQLDBEndpointIsolation, installKSQLDBEndpointFixture } from "./ksqldb-endpoint-smoke.mjs";

export async function checkKSQLDBEditor(page, openScreen, outputDir) {
  const removeEndpointFixture = await installKSQLDBEndpointFixture(page);
  await page.evaluate(() => Object.keys(sessionStorage).filter((key) => key.startsWith("kafkamenu.ksql.workspace.")).forEach((key) => sessionStorage.removeItem(key)));
  await openScreen("ksqlDB");
  await page.getByRole("button", { name: "SQL editor", exact: true }).click();
  const dialog = page.locator("dialog.ksql-editor-dialog[open]");
  const editor = dialog.locator('textarea[name="sql"]');
  await editor.fill("SELECT * FROM STREAM_NAME LIMIT 100;");
  await dialog.getByRole("button", { name: "Save draft", exact: true }).click();
  await dialog.locator("[data-new]").click();
  await editor.fill("SELECT ID\nFROM ORDERS\nLIMIT 25;");
  await dialog.getByTitle(/Rename Query 2/).click();
  const rename = dialog.locator(".ksql-tab-rename");
  await rename.fill("Live orders");
  await rename.press("Enter");
  const twoTabs = await dialog.getByRole("tab").count() === 2;
  const unsavedMarker = (await dialog.locator("[data-workspace-status]").textContent())?.includes("1 unsaved") ?? false;
  const result = {
    actionVisible: true,
    commonStyle: await dialog.evaluate((node) => node.classList.contains("editor-dialog") && getComputedStyle(node).padding === "0px"),
    editorVisible: await editor.isVisible(),
    lineNumbersVisible: await dialog.locator(".ksql-line-numbers").isVisible(),
    highlightedKeywords: await dialog.locator(".sql-keyword").count(),
    formatVisible: await dialog.getByRole("button", { name: "Format SQL", exact: true }).isVisible(),
    twoTabs,
    unsavedMarker,
  };
  await page.screenshot({ path: path.join(outputDir, "ksqldb-sql-editor.png"), fullPage: false });
  await dialog.getByRole("button", { name: "Close", exact: true }).click();
  await page.getByRole("button", { name: "SQL editor", exact: true }).click();
  const restored = page.locator("dialog.ksql-editor-dialog[open]");
  result.restoredTabs = await restored.getByRole("tab").count() === 2
    && await restored.getByRole("tab", { name: /Live orders/ }).isVisible()
    && await restored.locator('textarea[name="sql"]').inputValue() === "SELECT ID\nFROM ORDERS\nLIMIT 25;";
  await restored.getByRole("tab", { name: /Query 1/ }).click();
  await restored.locator('textarea[name="sql"]').fill("SELECT 'REVISION_ONE';");
  await restored.getByRole("button", { name: "Save draft", exact: true }).click();
  await restored.locator('textarea[name="sql"]').fill("SELECT 'REVISION_TWO';");
  await restored.getByRole("button", { name: "Save draft", exact: true }).click();
  const history = restored.locator("[data-history]");
  const historyAvailable = await history.locator("option").count() >= 2;
  await history.selectOption("0");
  result.revisionHistory = historyAvailable && await restored.locator('textarea[name="sql"]').inputValue() === "SELECT 'REVISION_ONE';";
  result.tabsAfterRevision = await restored.getByRole("tab").allTextContents();
  const liveOrdersTab = restored.getByRole("tab", { name: /Live orders/ });
  if (await liveOrdersTab.count() === 0) throw new Error(`ksqlDB tabs disappeared after restoring a revision: ${JSON.stringify(result)}`);
  await liveOrdersTab.click();
  await restored.locator('textarea[name="sql"]').press("Control+Alt+t");
  result.keyboardNewTab = await restored.getByRole("tab").count() === 3;
  result.clusterScopedStorage = await page.evaluate(() => Object.keys(sessionStorage).some((key) => key.startsWith("kafkamenu.ksql.workspace.") && !key.endsWith(".default")));
  result.operationControls = await restored.getByRole("button", { name: "Preview / run", exact: true }).isVisible()
    && await restored.locator("[data-row-limit]").inputValue() === "100"
    && await restored.locator("[data-byte-limit]").inputValue() === "4194304"
    && await restored.locator("[data-pause]").count() === 1
    && await restored.locator("[data-stop]").count() === 1;
  result.granularPermissions = await page.evaluate(async () => {
    const response = await fetch("/api/v1/access/effective", { cache: "no-store" });
    const body = await response.json();
    const allowed = new Set((body.capabilities ?? []).filter((item) => item.allowed).map((item) => item.name));
    return ["ksqldb.metadata_read", "ksqldb.pull_query", "ksqldb.push_query", "ksqldb.execute", "ksqldb.terminate"].every((name) => allowed.has(name));
  });
  const historyOptIn = restored.locator("[data-record-history]");
  result.historyOptInDefaultOff = !await historyOptIn.isChecked();
  const historyOptionsBefore = await restored.locator("[data-history] option").count();
  await historyOptIn.check();
  result.pullResult = await checkKSQLDBPullResult(page, restored);
  result.pushResult = await checkKSQLDBPushResult(page, restored);
  result.optInHistoryRecorded = await restored.locator("[data-history] option").count() > historyOptionsBefore;
  result.createWizard = await checkKSQLDBCreateWizard(page, restored);
  await restored.locator('textarea[name="sql"]').fill("DROP STREAM SMOKE_ONLY;");
  await restored.getByRole("button", { name: "Preview / run", exact: true }).click();
  await restored.locator("[data-confirmation]").waitFor({ state: "visible" });
  result.statementPreview = await restored.locator("[data-required-confirmation]").textContent() === "DROP SMOKE_ONLY"
    && await restored.getByRole("button", { name: "Execute statement", exact: true }).isDisabled();
  result.endpointIsolation = await checkKSQLDBEndpointIsolation(page, restored);
  await removeEndpointFixture();
  const topicLink = page.locator(".ksql-topic-link").first();
  await topicLink.waitFor({ state: "visible" });
  const linkedTopic = (await topicLink.textContent())?.trim() ?? "";
  await topicLink.click();
  await page.waitForFunction(() => window.location.hash === "#/topics");
  await page.waitForTimeout(2000);
  const topicNavigation = {
    linkedTopic,
    hash: await page.evaluate(() => window.location.hash),
    overviewVisible: await page.getByRole("button", { name: "Overview", exact: true }).isVisible(),
    selectedTopic: await page.locator("#topics-body tr").first().locator("td").nth(1).textContent(),
  };
  result.topicNavigation = { ...topicNavigation, ok: linkedTopic.length > 0 && topicNavigation.hash === "#/topics" && topicNavigation.overviewVisible && topicNavigation.selectedTopic === linkedTopic };
  return result;
}
