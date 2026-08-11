import { access, mkdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright-core";
import { checkLargeUsersDataset, installLargeUsersFixture } from "./large-dataset-fixture.mjs";
import { checkDetailsPanePreference } from "./details-pane-fixture.mjs";
import { checkAccessWorkspace } from "./access-workspace-fixture.mjs";
import { createCoreMutationFixtures } from "./core-mutation-fixtures.mjs";
import { establishOIDCSmokeSession } from "./oidc-smoke-session.mjs";
import { createClusterMutationFixtures } from "./cluster-mutation-fixtures.mjs";
import { checkKSQLDBEditor } from "./ksqldb-editor-smoke.mjs";
import { checkKafkaConnectEditor } from "./kafka-connect-editor-smoke.mjs";
import { checkMessageReadControls } from "./message-read-controls-fixture.mjs";
import { checkMessageProduceEditor } from "./message-produce-fixture.mjs";
import { checkMessageMasking } from "./message-masking-fixture.mjs";
import { checkConsumerGroupRefreshStability } from "./consumer-group-stability-fixture.mjs";
import { checkSchemaRegistrySummary } from "./schema-registry-summary-fixture.mjs";
import { checkTopicWorkspace } from "./topic-workspace-fixture.mjs";
import { measureTopicOverrides, mutationCases, prepareMutationAction } from "./mutation-dialog-cases.mjs";
import { validateClusterUI } from "./webui-cluster-validation.mjs";

const baseURL = process.env.KAFKAMENU_WEBUI_URL ?? "http://127.0.0.1:18080";
const rootPassword = process.env.KAFKAMENU_ROOT_PASSWORD;
const outputDir = path.resolve(process.env.KAFKAMENU_SMOKE_OUTPUT ?? "test-results/webui-smoke");
const viewportWidth = Number(process.env.KAFKAMENU_VIEWPORT_WIDTH ?? 1600);
const viewportHeight = Number(process.env.KAFKAMENU_VIEWPORT_HEIGHT ?? 900);
const localAssetsDir = process.env.KAFKAMENU_SMOKE_LOCAL_ASSETS === "1" ? path.resolve("assets/static") : null;
const expectedOfflineCluster = process.env.KAFKAMENU_EXPECT_OFFLINE_CLUSTER ?? "";
const mutationFixturesEnabled = process.env.KAFKAMENU_SMOKE_MUTATION_FIXTURES === "1";
const mutationFixtureScope = process.env.KAFKAMENU_SMOKE_MUTATION_SCOPE ?? "all";
const restartBarrierDir = process.env.KAFKAMENU_SMOKE_RESTART_BARRIER_DIR ? path.resolve(process.env.KAFKAMENU_SMOKE_RESTART_BARRIER_DIR) : "";
const oidcTestUsername = process.env.KAFKAMENU_OIDC_TEST_USERNAME ?? "kafkamenu-alice";
const oidcTestPassword = process.env.KAFKAMENU_OIDC_TEST_PASSWORD ?? "alice";
const largeDatasetEnabled = process.env.KAFKAMENU_SMOKE_LARGE_DATASET === "1";
const expectedSchemaSubject = process.env.KAFKAMENU_SMOKE_SCHEMA_SUBJECT ?? "";

if (!rootPassword) {
  throw new Error("KAFKAMENU_ROOT_PASSWORD is required");
}
if (!new Set(["all", "oidc-denial", "transfer-import", "message-read", "reassignment-restart", "reassignment-progress", "leadership-preferred", "consumer-groups", "consumer-groups-restart", "unsupported-compatibility", "unclean-election", "unclean-election-restart"]).has(mutationFixtureScope)) {
  throw new Error(`unsupported KAFKAMENU_SMOKE_MUTATION_SCOPE ${mutationFixtureScope}`);
}
if ((mutationFixtureScope.endsWith("-restart") || mutationFixtureScope === "unclean-election") && !restartBarrierDir) {
  throw new Error(`KAFKAMENU_SMOKE_RESTART_BARRIER_DIR is required for ${mutationFixtureScope}`);
}

await mkdir(outputDir, { recursive: true });
const browserPath = await resolveBrowserPath();
const browser = await chromium.launch({ executablePath: browserPath, headless: true });
const page = await browser.newPage({ viewport: { width: viewportWidth, height: viewportHeight } });
const failures = [];
const consoleErrors = [];

async function resolveBrowserPath() {
  const candidates = process.env.EDGE_PATH
    ? [process.env.EDGE_PATH]
    : process.platform === "win32"
      ? ["C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe", "C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe"]
      : ["/usr/bin/microsoft-edge", "/usr/bin/microsoft-edge-stable", "/usr/bin/chromium", "/usr/bin/chromium-browser", "/usr/bin/google-chrome"];
  for (const candidate of candidates) {
    try {
      await access(candidate);
      return candidate;
    } catch {
      // Try the next known browser location.
    }
  }
  throw new Error(`Chromium-family browser was not found; install one in this environment or set EDGE_PATH (checked: ${candidates.join(", ")})`);
}

async function routeLocalAssets(targetPage) {
  if (!localAssetsDir) return;
  await targetPage.route(`${baseURL}/`, async (route) => route.fulfill({
    contentType: "text/html; charset=utf-8",
    body: await readFile(path.join(localAssetsDir, "index.html")),
  }));
  await targetPage.route(`${baseURL}/js/main.js`, async (route) => route.fulfill({
    contentType: "text/javascript; charset=utf-8",
    body: await readFile(path.join(localAssetsDir, "js/main.js")),
  }));
  await targetPage.route(`${baseURL}/styles.css`, async (route) => route.fulfill({
    contentType: "text/css; charset=utf-8",
    body: await readFile(path.join(localAssetsDir, "styles.css")),
  }));
}

await routeLocalAssets(page);
if (largeDatasetEnabled) await installLargeUsersFixture(page, baseURL);

let restartRecoveryInProgress = false;
page.on("console", (message) => {
  if (message.type() !== "error") return;
  const text = message.text();
  if (restartRecoveryInProgress) return;
  if (mutationFixtureScope.endsWith("-restart") && text.includes("net::ERR_INCOMPLETE_CHUNKED_ENCODING")) return;
  consoleErrors.push(text);
});
page.on("pageerror", (error) => {
  if (!restartRecoveryInProgress) consoleErrors.push(error.stack ?? error.message);
});
page.on("response", (response) => {
  if (restartRecoveryInProgress) return;
  if (response.status() >= 400 && !response.url().includes("/test-connection")) {
    failures.push({ status: response.status(), method: response.request().method(), url: response.url() });
  }
});

async function ensureRootSession() {
  const rootLogin = page.locator("#root-login-button");
  if (!(await rootLogin.isVisible())) return;
  await rootLogin.click();
  await page.locator("#root-password").fill(rootPassword);
  const [loginResponse] = await Promise.all([
    page.waitForResponse((response) => response.url().endsWith("/api/v1/root/session") && response.request().method() === "POST"),
    page.locator("#root-login-form button[type=submit]").click(),
  ]);
  if (!loginResponse.ok()) {
    throw new Error(`root login failed: HTTP ${loginResponse.status()} ${await loginResponse.text()}`);
  }
  try {
    await page.locator("#identity-name").filter({ hasText: "root" }).waitFor();
  } catch (error) {
    const identity = await page.locator("#identity-name").textContent();
    const formError = await page.locator("#root-login-error").textContent();
    throw new Error(`root login response succeeded, but UI identity did not update (identity=${JSON.stringify(identity)}, error=${JSON.stringify(formError)}): ${error}`);
  }
}

await page.goto(baseURL, { waitUntil: "networkidle" });
await ensureRootSession();

await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 60000 });
const navigationLabels = await page.locator("#navigation .nav-button").allTextContents();
if (navigationLabels.length === 0) {
  throw new Error("authenticated shell loaded without navigation entries");
}
async function openScreen(label) {
  const menuToggle = page.locator("#menu-toggle");
  if (await menuToggle.isVisible()) await menuToggle.click();
  const escaped = label.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&");
  let lastError;
  for (let attempt = 0; attempt < 3; attempt += 1) {
    const navigation = page.locator("#navigation .nav-button").filter({ hasText: new RegExp(`^${escaped}$`) });
    await navigation.waitFor({ state: "attached" });
    await navigation.scrollIntoViewIfNeeded();
    await navigation.waitFor({ state: "visible" });
    // A platform response can update access/navigation state at the same
    // instant as the click. Resolve a fresh node and retry the SPA transition
    // instead of waiting 30 seconds on an event that never reached the shell.
    await navigation.click({ noWaitAfter: true });
    try {
      await page.waitForFunction(
        (expectedLabel) => document.querySelector("#navigation .nav-button.active")?.textContent?.trim() === expectedLabel,
        label,
        { timeout: 5000 },
      );
      lastError = null;
      break;
    } catch (error) {
      lastError = error;
    }
  }
  if (lastError) {
    const active = await page.locator("#navigation .nav-button.active").textContent().catch(() => null);
    throw new Error(`failed to open ${label}; active navigation is ${JSON.stringify(active)}: ${lastError}`);
  }
  // Let the screen-change handler replace the previous table with the new
  // resource loading state before deciding that loading has completed.
  await page.waitForTimeout(50);
}

const screens = [];
await page.waitForFunction(() => {
  const status = document.querySelector("#context-connection")?.textContent?.trim();
  return status === "Online" || status === "Offline";
}, null, { timeout: 30000 });
for (const label of navigationLabels) {
  await openScreen(label);
  await page.waitForFunction(() => {
    const row = document.querySelector("#topics-body tr");
    const text = row?.textContent?.replaceAll(/\s+/g, " ").trim() ?? "";
    const status = document.querySelector("#status-text")?.textContent?.trim() ?? "";
    return text !== "" && !text.startsWith("Loading ") && status !== "" && !status.startsWith("Loading ");
  }, null, { timeout: 30000 });
  if (label === "Clusters") {
    await page.locator(".principal-combobox").first().waitFor({ state: "attached", timeout: 30000 });
  }
  const slug = label.toLowerCase().replaceAll(/[^a-z0-9]+/g, "-").replaceAll(/(^-|-$)/g, "");
  const screen = await page.evaluate(() => {
    const visibleButtons = (selector) => [...document.querySelectorAll(selector)]
      .filter((element) => !element.hidden && element.getBoundingClientRect().width > 0)
      .map((element) => element.textContent?.trim()).filter(Boolean);
    const viewportWidth = document.documentElement.clientWidth;
    const overflow = [...document.querySelectorAll("body *")].filter((element) => {
      const rect = element.getBoundingClientRect();
      return rect.width > 0 && (rect.left < -1 || rect.right > viewportWidth + 1);
    }).slice(0, 20).map((element) => ({
      tag: element.tagName,
      id: element.id,
      className: typeof element.className === "string" ? element.className : "",
      left: Math.round(element.getBoundingClientRect().left),
      right: Math.round(element.getBoundingClientRect().right),
    }));
    return {
      title: document.querySelector("#screen-title")?.textContent?.trim(),
      description: document.querySelector("#screen-description")?.textContent?.trim(),
      actionBar: visibleButtons(".action-bar button"),
      screenActions: visibleButtons("#screen-actions button"),
      detailActions: visibleButtons("#details-actions button"),
      headers: [...document.querySelectorAll("thead th")].map((node) => node.textContent?.trim()),
      sortableHeaders: document.querySelectorAll("thead .table-sort-button").length,
      rowCount: document.querySelector("#topic-count")?.textContent?.trim(),
      pageSize: document.querySelector("#table-page-size")?.value,
      pageStatus: document.querySelector("#table-page-status")?.textContent?.trim(),
      firstRow: document.querySelector("#topics-body tr")?.textContent?.replaceAll(/\s+/g, " ").trim(),
      detailsTitle: document.querySelector("#details-title")?.textContent?.trim(),
      userSummaryCount: document.querySelectorAll(".selected-user-summary").length,
      principalSearchCount: document.querySelectorAll(".principal-combobox").length,
      status: document.querySelector("#status-text")?.textContent?.trim(),
      connectionStatus: document.querySelector("#context-connection")?.textContent?.trim(),
      sessionRefreshIntervalMs: Number(document.documentElement.dataset.sessionRefreshIntervalMs || 0),
      horizontalOverflow: document.documentElement.scrollWidth > viewportWidth,
      overflow,
    };
  });
  screens.push({ navigation: label, ...screen });
  await page.screenshot({ path: path.join(outputDir, `${slug}.png`), fullPage: false });
}

const largeDatasetCheck = largeDatasetEnabled ? await checkLargeUsersDataset(page, openScreen) : null;

const ksqlEditorCheck = await checkKSQLDBEditor(page, openScreen, outputDir);

const kafkaConnectCheck = await checkKafkaConnectEditor(page, openScreen, outputDir, screens.find((screen) => screen.navigation === "Kafka Connect")?.screenActions ?? []);

const detailsPaneCheck = await checkDetailsPanePreference(page, viewportWidth, ensureRootSession);

const accessWorkspaceCheck = await checkAccessWorkspace(page, navigationLabels, openScreen);
const messageReadControlsCheck = await checkMessageReadControls(page, openScreen);
const messageProduceCheck = await checkMessageProduceEditor(page, openScreen);
const messageMaskingCheck = await checkMessageMasking(page, openScreen);
const topicWorkspaceCheck = await checkTopicWorkspace(page, openScreen);
const consumerGroupStabilityCheck = await checkConsumerGroupRefreshStability(page, openScreen);
const schemaRegistrySummaryCheck = await checkSchemaRegistrySummary(page, openScreen, expectedSchemaSubject);

await openScreen("Brokers");
const configsView = page.locator("#screen-actions button", { hasText: /^Configs$/ });
await configsView.click();
await page.waitForFunction(() => {
  const text = document.querySelector("#topics-body tr")?.textContent?.trim() ?? "";
  return text !== "" && !text.startsWith("Loading");
}, null, { timeout: 30000 });
const brokerPaginationCheck = {
  actions: await page.locator("#screen-actions button").allTextContents(),
  paginationVisible: await page.locator(".table-pagination").isVisible(),
  initialStatus: await page.locator("#table-page-status").textContent(),
  initialCount: await page.locator("#topic-count").textContent(),
  nextDisabled: await page.locator("#table-next").isDisabled(),
  secondStatus: "",
};
if (!brokerPaginationCheck.nextDisabled) {
  await page.locator("#table-next").click();
  await page.waitForFunction(() => document.querySelector("#table-page-status")?.textContent?.trim().startsWith("Page 2 of "), null, { timeout: 30000 });
  brokerPaginationCheck.secondStatus = await page.locator("#table-page-status").textContent() ?? "";
}

const transferChecks = [];
for (const transfer of [{ screen: "ACLs", format: "kafkamenu.acls", field: "acls" }, { screen: "Quotas", format: "kafkamenu.quotas", field: "quotas" }]) {
  await openScreen(transfer.screen);
  const importButton = page.locator("#screen-actions button", { hasText: /^Import$/ });
  const exportButton = page.locator("#screen-actions button", { hasText: /^Export$/ });
  const check = { ...transfer, importVisible: await importButton.isVisible(), exportVisible: await exportButton.isVisible(), documentValid: false, filename: "" };
  if (check.exportVisible) {
    const [download] = await Promise.all([page.waitForEvent("download"), exportButton.click()]);
    check.filename = download.suggestedFilename();
    const downloadedPath = await download.path();
    if (downloadedPath) {
      const document = JSON.parse(await readFile(downloadedPath, "utf8"));
      check.documentValid = document.format === transfer.format && document.version === 1 && Array.isArray(document[transfer.field]);
    }
  }
  transferChecks.push(check);
}

await openScreen("Audit");
await page.waitForTimeout(250);
const paginationCheck = {
  initialStatus: await page.locator("#table-page-status").textContent(),
  secondStatus: "",
  sortedStatus: "",
  sortDirection: "",
  visibleRows: 0,
};
const nextPage = page.locator("#table-next");
if (!(await nextPage.isDisabled())) {
  await nextPage.click();
  await page.waitForFunction(() => document.querySelector("#table-page-status")?.textContent?.startsWith("Page 2 of "), null, { timeout: 30000 });
  paginationCheck.secondStatus = await page.locator("#table-page-status").textContent() ?? "";
  paginationCheck.visibleRows = await page.locator("#topics-body tr:visible").count();
  await page.locator("thead .table-sort-button").first().click();
  await page.waitForFunction(() => document.querySelector("#table-page-status")?.textContent?.startsWith("Page 1 of ") && document.querySelector("thead th")?.getAttribute("aria-sort") === "ascending", null, { timeout: 30000 });
  paginationCheck.sortedStatus = await page.locator("#table-page-status").textContent() ?? "";
  paginationCheck.sortDirection = await page.locator("thead th").first().getAttribute("aria-sort") ?? "";
}

const dialogs = [];
const mutationDialogs = [];
const fixtureResults = [];
const fixtureCleanupErrors = [];
await openScreen("Clusters");
await page.waitForTimeout(250);
let offlineCheck = null;
if (expectedOfflineCluster) {
  const row = page.locator("#topics-body tr").filter({ hasText: expectedOfflineCluster });
  await row.getByText("Offline", { exact: true }).waitFor({ timeout: 30000 });
  await row.click();
  await page.locator("#details-list").getByText("Problem", { exact: true }).waitFor({ timeout: 30000 });
  const details = await page.locator("#details-list").innerText();
  offlineCheck = {
    cluster: expectedOfflineCluster,
    row: (await row.innerText()).replaceAll(/\s+/g, " ").trim(),
    hasOperatorMessage: details.includes("Unable to connect to the Kafka cluster"),
    eofCount: (details.match(/EOF/g) ?? []).length,
  };
}
const clusterActions = {};
for (const action of ["Create cluster", "Edit", "Delete"]) {
  const button = page.locator("#screen-actions button", { hasText: action });
  if (!(await button.isVisible())) continue;
  clusterActions[action] = { disabled: await button.isDisabled() };
  if (await button.isDisabled()) continue;
  await button.click();
  const dialog = page.locator("dialog[open]");
  dialogs.push({
    screen: "Clusters",
    action,
    title: await dialog.locator("h2").textContent(),
    labels: await dialog.locator("label > span").allTextContents(),
    buttons: await dialog.getByRole("button").allTextContents(),
    saslOptions: await dialog.locator("#cluster-editor-sasl option").allTextContents(),
    saslDisabledOptions: await dialog.locator("#cluster-editor-sasl option:disabled").allTextContents(),
    kafkaVersionControl: await dialog.locator("#cluster-editor-kafka-version").evaluate((element) => ({
      tag: element.tagName,
      required: element.required,
      value: element.value,
    })),
    kafkaVersionOptions: await dialog.locator("#cluster-editor-kafka-version option").evaluateAll((options) => options.map((option) => ({
      text: option.textContent ?? "",
      value: option.value,
      disabled: option.disabled,
    }))),
    kerberosPathFields: await dialog.locator('input[name*=path], input[id*=path]').count(),
    kerberosAuthOptions: await dialog.locator("#cluster-editor-kerberos-auth-type option").allTextContents(),
  });
  const cancel = dialog.getByRole("button", { name: "Cancel", exact: true });
  if (await cancel.isVisible()) await cancel.click();
}

await openScreen("Connection Materials");
await page.waitForTimeout(250);
for (const mode of ["TLS", "Kerberos"]) {
  const modeButton = page.locator("#screen-actions button", { hasText: new RegExp(`^${mode}$`) });
  if (await modeButton.isVisible()) await modeButton.click();
  await page.waitForTimeout(100);
  const add = page.locator("#screen-actions button", { hasText: /^Add$/ });
  if (!(await add.isVisible()) || await add.isDisabled()) continue;
  await add.click();
  const dialog = page.locator("dialog[open]");
  dialogs.push({
    screen: "Connection Materials",
    action: `${mode} Add`,
    title: await dialog.locator("h2").textContent(),
    labels: await dialog.locator("label > span").allTextContents(),
    buttons: await dialog.getByRole("button").allTextContents(),
    contentFields: await dialog.locator("input[type=file]").count(),
    pathFields: await dialog.locator('input[name*=path], input[id*=path]').count(),
  });
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
}

await openScreen("Users");
await page.waitForTimeout(250);
const accessTab = page.locator("#users-workspace-toolbar button", { hasText: /^Roles & groups$/ });
if (await accessTab.isVisible()) await accessTab.click();
const profilesTab = page.locator("#users-workspace-toolbar button", { hasText: /^Role sets$/ });
if (await profilesTab.isVisible()) await profilesTab.click();
await page.waitForTimeout(100);
const createGroup = page.locator("#users-workspace-toolbar button", { hasText: /^Create role set$/ });
if (await createGroup.isVisible()) {
  await createGroup.click();
  const dialog = page.locator("dialog[open]");
  dialogs.push({
    screen: "Users",
    action: "Create role set",
    title: await dialog.locator("h2").textContent(),
    labels: await dialog.locator("label > span").allTextContents(),
    buttons: await dialog.getByRole("button").allTextContents(),
  });
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
}

const fixtureACL = {
  resource_type: "Topic", resource_name: "kafkamenu-smoke-fixture", pattern_type: "Literal",
  principal: "User:kafkamenu-smoke", host: "*", operation: "Describe", permission_type: "Allow",
};
const fixtureQuota = {
  entity: [{ type: "user", match: "exact", name: "kafkamenu-smoke" }],
  config_key: "producer_byte_rate", value: 1024, remove: false, validate_only: false,
};
const fixtureConsumerTopic = "kafkamenu-stage15-consumer";
const fixtureInactiveGroup = "kafkamenu-stage15-inactive";
const fixtureStaticGroup = "kafkamenu-stage15-static";
const fixtureStaticMember = "kafkamenu-stage15-static-1";
const fixtureReassignmentTopic = "kafkamenu-stage15-reassignment";
const fixtureCancellationTopic = "kafkamenu-stage15-cancel";
const fixtureTopicLifecycle = "kafkamenu-stage15-topic-lifecycle";
const fixtureUncleanTopic = "kafkamenu-stage15-unclean";
const fixtureUncleanGroup = "stage15-unclean-recovery";
const fixtureUncleanReadRole = "stage15-unclean-read";
const fixtureUncleanElectionRole = "stage15-unclean-election";

async function browserAPI(pathname, method, body, idempotencyKey = "") {
  const response = await page.evaluate(async ({ pathname, method, body, idempotencyKey }) => {
    const prefix = "kafkamenu_csrf=";
    const csrf = document.cookie.split(";").map((item) => item.trim()).find((item) => item.startsWith(prefix))?.slice(prefix.length) ?? "";
    const headers = { Accept: "application/json", "Content-Type": "application/json", "X-KafkaMenu-CSRF": decodeURIComponent(csrf) };
    if (idempotencyKey) headers["Idempotency-Key"] = idempotencyKey;
    const result = await fetch(pathname, { method, headers, body: body === undefined ? undefined : JSON.stringify(body), cache: "no-store" });
    const text = await result.text();
    let payload = null;
    try { payload = text ? JSON.parse(text) : null; } catch { payload = { text }; }
    return { status: result.status, ok: result.ok, payload };
  }, { pathname, method, body, idempotencyKey });
  if (!response.ok) throw new Error(`${method} ${pathname}: HTTP ${response.status} ${JSON.stringify(response.payload)}`);
  return response.payload;
}

async function cleanupAPI(pathname, method, body, idempotencyKey = "") {
  return contextAPI(page.context(), pathname, method, body, idempotencyKey);
}

async function contextAPI(context, pathname, method, body, idempotencyKey = "", origin = baseURL) {
  const cookies = await context.cookies();
  const csrf = cookies.find((cookie) => cookie.name === "kafkamenu_csrf")?.value ?? "";
  const headers = { Accept: "application/json", "Content-Type": "application/json", "X-KafkaMenu-CSRF": csrf };
  if (idempotencyKey) headers["Idempotency-Key"] = idempotencyKey;
  const response = await context.request.fetch(new URL(pathname, origin).toString(), {
    method, headers, data: body,
  });
  const text = await response.text();
  let payload = null;
  try { payload = text ? JSON.parse(text) : null; } catch { payload = { text }; }
  return { status: response.status(), ok: response.ok(), payload };
}

async function waitForDurableOperation(response, timeoutMs = 30000) {
  const operationID = response?.operation?.id ?? response?.operation_id;
  if (!operationID) throw new Error(`durable operation response has no id: ${JSON.stringify(response)}`);
  const terminal = new Set(["succeeded", "reconciled", "failed", "partial", "outcome_unknown"]);
  const deadline = Date.now() + timeoutMs;
  let operation = response.operation;
  while (!terminal.has(operation.status) && Date.now() < deadline) {
    await page.waitForTimeout(250);
    const listing = await browserAPI("/api/v1/operations?page_size=100", "GET");
    operation = listing.operations?.find((item) => item.id === operationID) ?? operation;
  }
  if (!terminal.has(operation.status)) throw new Error(`operation ${operationID} remained ${operation.status} after ${timeoutMs}ms`);
  return { ...response, operation };
}

async function waitForDurableOperationContext(context, response, origin = baseURL, timeoutMs = 60000) {
  const operationID = response?.operation?.id ?? response?.operation_id;
  if (!operationID) throw new Error(`durable operation response has no id: ${JSON.stringify(response)}`);
  const terminal = new Set(["succeeded", "reconciled", "failed", "partial", "outcome_unknown"]);
  const deadline = Date.now() + timeoutMs;
  let operation = response.operation;
  while (!terminal.has(operation.status) && Date.now() < deadline) {
    await page.waitForTimeout(250);
    const listing = await contextAPI(context, "/api/v1/operations?page_size=100", "GET", undefined, "", origin);
    if (!listing.ok) throw new Error(`list OIDC operations: HTTP ${listing.status} ${JSON.stringify(listing.payload)}`);
    operation = listing.payload.operations?.find((item) => item.id === operationID) ?? operation;
  }
  if (!terminal.has(operation.status)) throw new Error(`operation ${operationID} remained ${operation.status} after ${timeoutMs}ms`);
  return { ...response, operation };
}

const { waitForBarrierFile, runBrokerConfigMutationFixture, runTopicMessageLifecycleFixture, cleanupMutationFixtures, runTransferImportFixtures, runMessageReadFixture, runConsumerGroupMutationFixtures, runConsumerGroupRestartFixture, runSCRAMMutationFixture } = createCoreMutationFixtures({ page, browserAPI, cleanupAPI, waitForDurableOperation, openScreen, ensureRootSession, baseURL, restartBarrierDir, fixtureResults, fixtureCleanupErrors, fixtureACL, fixtureQuota, fixtureConsumerTopic, fixtureInactiveGroup, fixtureStaticGroup, fixtureStaticMember, fixtureTopicLifecycle, fixtureUncleanGroup, fixtureUncleanReadRole, fixtureUncleanElectionRole });

const { runReassignmentMutationFixture, runReassignmentCancellationFixture, runPreferredLeaderMutationFixture, runClusterFeatureMutationFixtures, runReadonlyPolicyFixture, runUnsupportedCompatibilityFixture } = createClusterMutationFixtures({ page, browserAPI, cleanupAPI, waitForDurableOperation, openScreen, ensureRootSession, baseURL, mutationFixtureScope, restartBarrierDir, fixtureResults, fixtureCleanupErrors, fixtureACL, fixtureReassignmentTopic, fixtureCancellationTopic });

async function runDeniedCapabilityFixture() {
  const active = await browserAPI("/api/v1/bootstrap", "GET");
  const activeClusterID = active?.active_cluster?.id;
  if (!activeClusterID) throw new Error("denied fixture cannot resolve the active cluster");

  const guestContext = await browser.newContext({ viewport: { width: viewportWidth, height: viewportHeight } });
  const guestPage = await guestContext.newPage();
  await routeLocalAssets(guestPage);
  let principal = null;
  try {
    await guestPage.goto(new URL("/auth/oidc/login", baseURL).toString(), { waitUntil: "domcontentloaded" });
    await guestPage.locator("#username").fill(oidcTestUsername);
    await guestPage.locator("#password").fill(oidcTestPassword);
    await guestPage.locator("#kc-login").click();
    if (guestPage.url().includes("/login-actions/required-action")) {
      const profileValues = {
        firstName: "Kafka Menu",
        lastName: "Alice",
        email: `${oidcTestUsername}@example.invalid`,
      };
      for (const [id, value] of Object.entries(profileValues)) {
        const field = guestPage.locator(`#${id}`);
        if (await field.count() > 0 && await field.isEditable() && !(await field.inputValue()).trim()) await field.fill(value);
      }
      const submit = guestPage.locator("#kc-form-buttons input[type=submit], #kc-form-buttons button[type=submit]").first();
      if (await submit.count() === 0) throw new Error(`unsupported Keycloak required action at ${guestPage.url()}`);
      await submit.click();
    }

    const callbackURL = new URL(guestPage.url());
    if (callbackURL.pathname === "/auth/oidc/callback" && callbackURL.origin !== new URL(baseURL).origin) {
      throw new Error(`OIDC callback origin ${callbackURL.origin} does not match WebUI origin ${new URL(baseURL).origin}; use the PUBLIC_BASE_URL host`);
    }

    const oidcDeadline = Date.now() + 30000;
    let oidcSession = null;
    while (Date.now() < oidcDeadline) {
      const response = await contextAPI(guestContext, "/api/v1/oidc/session", "GET", undefined, "", baseURL);
      if (response.ok && response.payload?.authenticated) {
        oidcSession = response.payload;
        break;
      }
      await guestPage.waitForTimeout(250);
    }
    if (!oidcSession) throw new Error(`OIDC login did not establish a Kafka Menu session; final URL=${guestPage.url()}`);

    const principals = await browserAPI("/api/v1/access/principals", "GET");
    principal = principals.principals?.find((item) => item.username === oidcTestUsername) ?? null;
    if (!principal) throw new Error(`OIDC principal ${oidcTestUsername} was not registered`);
    const assignmentPath = `/api/v1/access/users/${encodeURIComponent(principal.source)}/${encodeURIComponent(principal.id)}/groups`;
    if (oidcSession.assigned) {
      const removed = await cleanupAPI(assignmentPath, "PUT", { group_ids: [] });
      if (!removed.ok) throw new Error(`remove existing guest assignment: HTTP ${removed.status} ${JSON.stringify(removed.payload)}`);
      await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "DELETE", {
        principal_source: principal.source,
        principal_id: principal.id,
      });
      await guestPage.reload({ waitUntil: "domcontentloaded" });
      const unassigned = await contextAPI(guestContext, "/api/v1/oidc/session", "GET", undefined, "", baseURL);
      if (!unassigned.ok || !unassigned.payload?.authenticated || unassigned.payload?.assigned) {
        throw new Error(`OIDC assignment normalization failed: HTTP ${unassigned.status} ${JSON.stringify(unassigned.payload)}`);
      }
    }
    const assigned = await cleanupAPI(assignmentPath, "PUT", { group_ids: ["guest"] });
    if (!assigned.ok) throw new Error(`assign guest group: HTTP ${assigned.status} ${JSON.stringify(assigned.payload)}`);
    const membership = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "PUT", {
      principal_source: principal.source,
      principal_id: principal.id,
    });
    if (!membership.ok) throw new Error(`assign cluster member: HTTP ${membership.status} ${JSON.stringify(membership.payload)}`);

    await guestPage.reload({ waitUntil: "domcontentloaded" });
    await guestPage.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
    const guestEffective = await contextAPI(guestContext, "/api/v1/access/effective", "GET", undefined, "", baseURL);
    if (!guestEffective.ok) throw new Error(`load guest effective access: HTTP ${guestEffective.status} ${JSON.stringify(guestEffective.payload)}`);
    const guestTopicCreate = guestEffective.payload?.capabilities?.find((item) => item.name === "topic.create");
    if (guestTopicCreate?.allowed) throw new Error(`guest server access allows topic.create: ${JSON.stringify(guestTopicCreate)}`);
    const topicsLink = guestPage.locator("#navigation .nav-button").filter({ hasText: /^Topics & Messages$/ });
    await topicsLink.click();
    await guestPage.waitForFunction(() => document.querySelector("#navigation .nav-button.active")?.textContent?.trim() === "Topics & Messages", null, { timeout: 30000 });
    const createDisabled = await guestPage.locator("#screen-actions button").filter({ hasText: /^Create topic$/ }).isDisabled();
    if (!createDisabled) throw new Error("guest capability left Create topic enabled");

    const denied = await contextAPI(guestContext, "/api/v1/acls", "POST", { bindings: [fixtureACL] }, crypto.randomUUID(), new URL(guestPage.url()).origin);
    if (denied.status !== 403 || denied.payload?.error?.code !== "forbidden") {
      throw new Error(`guest ACL mutation was not denied: HTTP ${denied.status} ${JSON.stringify(denied.payload)}`);
    }
    const consumerDenied = await contextAPI(guestContext, `/api/v1/consumer-groups/${encodeURIComponent(fixtureInactiveGroup)}/offset-reset/preview`, "POST", {
      topic: fixtureConsumerTopic,
      partitions: [0],
      mode: "latest",
    }, "", new URL(guestPage.url()).origin);
    if (consumerDenied.status !== 403 || consumerDenied.payload?.error?.code !== "forbidden") {
      throw new Error(`guest consumer offset reset was not denied: HTTP ${consumerDenied.status} ${JSON.stringify(consumerDenied.payload)}`);
    }
    fixtureResults.push({ name: "Capability denial", result: { status: "succeeded", ui_disabled: true, acl_api_status: denied.status, consumer_api_status: consumerDenied.status } });
  } finally {
    if (principal) {
      const assignmentPath = `/api/v1/access/users/${encodeURIComponent(principal.source)}/${encodeURIComponent(principal.id)}/groups`;
      const membership = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "DELETE", {
        principal_source: principal.source,
        principal_id: principal.id,
      });
      const assignment = await cleanupAPI(assignmentPath, "PUT", { group_ids: [] });
      if (!membership.ok || !assignment.ok) {
        fixtureCleanupErrors.push(`denied fixture cleanup failed: membership=${membership.status} assignment=${assignment.status}`);
      }
    }
    await guestContext.close();
  }
}

async function runUncleanElectionFixture() {
  const active = await browserAPI("/api/v1/bootstrap", "GET");
  const activeClusterID = active?.active_cluster?.id;
  if (!activeClusterID) throw new Error("unclean fixture cannot resolve the active cluster");

  const fixture = await browserAPI(`/api/v1/topics/${encodeURIComponent(fixtureUncleanTopic)}`, "GET");
  const fixturePartition = fixture?.topic?.partitions?.find((item) => item.id === 0);
  const fixtureReplicas = [...(fixturePartition?.replicas ?? [])].sort((left, right) => left - right);
  if (!fixturePartition || JSON.stringify(fixtureReplicas) !== JSON.stringify([1, 2]) || fixture?.topic?.configs?.["min.insync.replicas"] !== "2") {
    throw new Error(`unclean fixture is missing or has stale metadata; recreate destructive volumes: ${JSON.stringify(fixture)}`);
  }
  if (fixturePartition.leader < 0) {
    throw new Error(`unclean fixture is already leaderless; recreate destructive volumes: ${JSON.stringify(fixturePartition)}`);
  }

  const denied = await contextAPI(page.context(), "/api/v1/leadership/unclean", "POST", {
    topic: fixtureUncleanTopic,
    partitions: [0],
    confirmation: `I ACCEPT DATA LOSS UNCLEAN ELECT ${fixtureUncleanTopic}:0`,
  }, crypto.randomUUID(), baseURL);
  if (denied.status !== 403 || denied.payload?.error?.code !== "forbidden") {
    throw new Error(`built-in root/admin unclean denial failed: HTTP ${denied.status} ${JSON.stringify(denied.payload)}`);
  }

  const readRole = await cleanupAPI("/api/v1/access/roles", "POST", {
    id: fixtureUncleanReadRole,
    name: "Stage 15 unclean read context",
    description: "Disposable cluster, broker and topic visibility",
    permissions: [
      { resource: "CLUSTER", action: "READ" },
      { resource: "NODE", action: "READ" },
      { resource: "TOPIC", action: "READ" },
    ],
  });
  if (!readRole.ok) throw new Error(`create unclean read role: HTTP ${readRole.status} ${JSON.stringify(readRole.payload)}`);
  const electionRole = await cleanupAPI("/api/v1/access/roles", "POST", {
    id: fixtureUncleanElectionRole,
    name: "Stage 15 unclean election",
    description: "Disposable data-loss election permission",
    permissions: [{ resource: "NODE", action: "ELECT_UNCLEAN_LEADER" }],
  });
  if (!electionRole.ok) throw new Error(`create unclean election role: HTTP ${electionRole.status} ${JSON.stringify(electionRole.payload)}`);
  const clusterPattern = `^${activeClusterID.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`;
  const topicPattern = `^${fixtureUncleanTopic.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`;
  const group = await cleanupAPI("/api/v1/access/groups", "POST", {
    id: fixtureUncleanGroup,
    name: "Stage 15 unclean recovery",
    description: "Disposable data-loss election fixture",
    role_bindings: [
      { role_id: fixtureUncleanReadRole, cluster_patterns: [clusterPattern] },
      { role_id: fixtureUncleanElectionRole, cluster_patterns: [clusterPattern], resource_patterns: [topicPattern] },
    ],
  });
  if (!group.ok) throw new Error(`create unclean custom group: HTTP ${group.status} ${JSON.stringify(group.payload)}`);

  const oidcContext = await browser.newContext({ viewport: { width: viewportWidth, height: viewportHeight } });
  const oidcPage = await oidcContext.newPage();
  await routeLocalAssets(oidcPage);
  let principal = null;
  try {
    const session = await establishOIDCSmokeSession({ page: oidcPage, context: oidcContext, baseURL, username: oidcTestUsername, password: oidcTestPassword, contextAPI });

    const principals = await browserAPI("/api/v1/access/principals", "GET");
    principal = principals.principals?.find((item) => item.username === oidcTestUsername) ?? null;
    if (!principal) throw new Error(`OIDC principal ${oidcTestUsername} was not registered`);
    const assignmentPath = `/api/v1/access/users/${encodeURIComponent(principal.source)}/${encodeURIComponent(principal.id)}/groups`;
    if (session.assigned) {
      await cleanupAPI(assignmentPath, "PUT", { group_ids: [] });
      await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "DELETE", { principal_source: principal.source, principal_id: principal.id });
    }
    const assignment = await cleanupAPI(assignmentPath, "PUT", { group_ids: [fixtureUncleanGroup] });
    const membership = await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "PUT", { principal_source: principal.source, principal_id: principal.id });
    if (!assignment.ok || !membership.ok) throw new Error(`assign unclean principal: group=${assignment.status} cluster=${membership.status}`);

    await oidcPage.reload({ waitUntil: "domcontentloaded" });
    await oidcPage.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 30000 });
    const effective = await contextAPI(oidcContext, "/api/v1/access/effective", "GET", undefined, "", baseURL);
    const grant = effective.payload?.capabilities?.find((item) => item.name === "broker.elect_unclean_leader");
    if (!effective.ok || !grant?.granted) throw new Error(`unclean capability is not granted: ${JSON.stringify(effective.payload)}`);

    await mkdir(restartBarrierDir, { recursive: true });
    await writeFile(path.join(restartBarrierDir, "authorized"), "");
    await waitForBarrierFile("leaderless");

    const leaderlessDeadline = Date.now() + 90000;
    let leaderless = null;
    let partition = null;
    while (Date.now() < leaderlessDeadline) {
      leaderless = await contextAPI(oidcContext, `/api/v1/topics/${encodeURIComponent(fixtureUncleanTopic)}`, "GET", undefined, "", baseURL);
      partition = leaderless.payload?.topic?.partitions?.find((item) => item.id === 0) ?? null;
      if (leaderless.ok && partition?.leader < 0) break;
      await oidcPage.waitForTimeout(1000);
    }
    if (!leaderless?.ok || !partition || partition.leader >= 0) throw new Error(`fixture partition did not become leaderless: ${JSON.stringify(partition ?? leaderless?.payload)}`);

    const submitted = await contextAPI(oidcContext, "/api/v1/leadership/unclean", "POST", {
      topic: fixtureUncleanTopic,
      partitions: [0],
      confirmation: `I ACCEPT DATA LOSS UNCLEAN ELECT ${fixtureUncleanTopic}:0`,
    }, crypto.randomUUID(), baseURL);
    if (!submitted.ok) throw new Error(`unclean election submit: HTTP ${submitted.status} ${JSON.stringify(submitted.payload)}`);
    let restartReconciled = false;
    if (mutationFixtureScope === "unclean-election-restart") {
      const operationID = submitted.payload?.operation?.id ?? submitted.payload?.operation_id ?? "";
      const operationStatus = submitted.payload?.operation?.status ?? "";
      if (!operationID || !["submitted", "outcome_unknown"].includes(operationStatus)) {
        throw new Error(`unclean restart requires an unfinished durable operation: ${JSON.stringify(submitted.payload)}`);
      }
      restartRecoveryInProgress = true;
      await writeFile(path.join(restartBarrierDir, "submitted.json"), JSON.stringify({ operation_id: operationID }, null, 2));
      await waitForBarrierFile("resume");
      await page.goto(baseURL, { waitUntil: "domcontentloaded" });
      await ensureRootSession();
      await establishOIDCSmokeSession({ page: oidcPage, context: oidcContext, baseURL, username: oidcTestUsername, password: oidcTestPassword, contextAPI });
      restartRecoveryInProgress = false;
      restartReconciled = true;
    }
    const result = await waitForDurableOperationContext(oidcContext, submitted.payload, baseURL);
    if (!["succeeded", "reconciled", "outcome_unknown"].includes(result.operation.status)) throw new Error(`unclean election ended in ${result.operation.status}`);

    await writeFile(path.join(restartBarrierDir, "elected"), "");
    await waitForBarrierFile("verified");
    fixtureResults.push({ name: "Unclean leader election", result: { ...result, data_loss_proven: true, default_denial_proven: true, outcome_unknown_confirmed_by_broker_state: result.operation.status === "outcome_unknown", restart_reconciled: restartReconciled } });
    await waitForBarrierFile("recovered");
  } finally {
    if (principal) {
      await cleanupAPI(`/api/v1/clusters/${encodeURIComponent(activeClusterID)}/members`, "DELETE", { principal_source: principal.source, principal_id: principal.id });
      await cleanupAPI(`/api/v1/access/users/${encodeURIComponent(principal.source)}/${encodeURIComponent(principal.id)}/groups`, "PUT", { group_ids: [] });
    }
    await oidcContext.close();
    const deleted = await cleanupAPI(`/api/v1/access/groups/${encodeURIComponent(fixtureUncleanGroup)}`, "DELETE");
    if (!deleted.ok && deleted.status !== 404) fixtureCleanupErrors.push(`unclean custom group cleanup failed: HTTP ${deleted.status}`);
    for (const roleID of [fixtureUncleanElectionRole, fixtureUncleanReadRole]) {
      const roleDeleted = await cleanupAPI(`/api/v1/access/roles/${encodeURIComponent(roleID)}`, "DELETE");
      if (!roleDeleted.ok && roleDeleted.status !== 404) fixtureCleanupErrors.push(`unclean custom role cleanup failed for ${roleID}: HTTP ${roleDeleted.status}`);
    }
  }
}

if (mutationFixturesEnabled) {
  await cleanupMutationFixtures();
  try {
    if (mutationFixtureScope === "all") {
      await runTransferImportFixtures();
      await runMessageReadFixture();
      await runTopicMessageLifecycleFixture();
      await runBrokerConfigMutationFixture();
      await runSCRAMMutationFixture();
      await runConsumerGroupMutationFixtures();
      await runReassignmentCancellationFixture();
      await runReassignmentMutationFixture();
      await runPreferredLeaderMutationFixture();
      await runClusterFeatureMutationFixtures();
      await runReadonlyPolicyFixture();
      await runUnsupportedCompatibilityFixture();
    }
    if (mutationFixtureScope === "reassignment-restart") await runReassignmentMutationFixture();
    if (mutationFixtureScope === "reassignment-progress") await runReassignmentCancellationFixture();
    if (mutationFixtureScope === "leadership-preferred") {
      await runReassignmentMutationFixture();
      await runPreferredLeaderMutationFixture();
    }
    if (mutationFixtureScope === "consumer-groups") await runConsumerGroupMutationFixtures();
    if (mutationFixtureScope === "consumer-groups-restart") await runConsumerGroupRestartFixture();
    if (mutationFixtureScope === "unsupported-compatibility") await runUnsupportedCompatibilityFixture();
    if (mutationFixtureScope === "unclean-election" || mutationFixtureScope === "unclean-election-restart") await runUncleanElectionFixture();
    if (mutationFixtureScope === "transfer-import") await runTransferImportFixtures();
    if (mutationFixtureScope === "message-read") await runMessageReadFixture();
    if (mutationFixtureScope === "all" || mutationFixtureScope === "oidc-denial") await runDeniedCapabilityFixture();
  } catch (error) {
    await cleanupMutationFixtures();
    throw error;
  }
}

for (const [screen, action] of mutationCases) {
  await openScreen(screen);
  await prepareMutationAction(page, screen, action);
  const button = page.locator("#screen-actions button").filter({ hasText: new RegExp(`^${action.replaceAll(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`) });
  await button.waitFor({ state: "visible" });
  const disabled = await button.isDisabled();
  if (disabled) {
    mutationDialogs.push({ screen, action, disabled, reason: "Docker fixture does not expose a selectable/supported target" });
    continue;
  }
  await button.click();
  const dialog = page.locator("dialog[open]");
  await dialog.waitFor({ state: "visible" });
  const contextLabels = await dialog.locator("dl dt").allTextContents();
  const contextValues = await dialog.locator("dl dd").allTextContents();
  const dialogMetrics = await dialog.evaluate((element) => {
    const rect = element.getBoundingClientRect();
    const titleRect = element.querySelector("h2")?.getBoundingClientRect();
    const actionsRect = element.querySelector(".dialog-actions")?.getBoundingClientRect();
    const viewportWidth = document.documentElement.clientWidth;
    const overflowing = [...element.querySelectorAll("*")].filter((child) => {
      const childRect = child.getBoundingClientRect();
      return child.scrollWidth > child.clientWidth + 1 || childRect.left < rect.left - 1 || childRect.right > rect.right + 1;
    }).slice(0, 8).map((child) => ({ tag: child.tagName, id: child.id, className: typeof child.className === "string" ? child.className : "", clientWidth: child.clientWidth, scrollWidth: child.scrollWidth }));
    return {
      clientWidth: element.clientWidth,
      scrollWidth: element.scrollWidth,
      left: rect.left,
      right: rect.right,
      viewportWidth,
      titleRightGap: titleRect ? Math.round(rect.right - titleRect.right) : null,
      actionsRightGap: actionsRect ? Math.round(rect.right - actionsRect.right) : null,
      overflowing,
    };
  });
  const dialogOverflow = dialogMetrics.scrollWidth > dialogMetrics.clientWidth + 1 || dialogMetrics.left < -1 || dialogMetrics.right > dialogMetrics.viewportWidth + 1;
  const topicOverridesLayout = await measureTopicOverrides(dialog, screen, action);
  mutationDialogs.push({
    screen,
    action,
    disabled,
    title: await dialog.locator("h2").textContent(),
    contextLabels,
    contextValues,
    dialogOverflow,
    dialogMetrics,
    topicOverridesLayout,
    buttons: await dialog.getByRole("button").allTextContents(),
  });
  const cancel = dialog.getByRole("button", { name: "Cancel", exact: true });
  if (await cancel.isVisible()) await cancel.click();
  else await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden" });
}
if (mutationFixturesEnabled) await cleanupMutationFixtures();

const report = {
  baseURL,
  localAssets: Boolean(localAssetsDir),
  viewport: { width: viewportWidth, height: viewportHeight },
  checkedAt: new Date().toISOString(),
  identity: await page.locator("#identity-name").textContent(),
  navigationLabels,
  screens,
  paginationCheck,
  brokerPaginationCheck,
  transferChecks,
  dialogs,
  mutationDialogs,
  mutationFixturesEnabled,
  mutationFixtureScope,
  fixtureResults,
  fixtureCleanupErrors,
  clusterActions,
  offlineCheck,
  largeDatasetCheck,
  accessWorkspaceCheck,
  detailsPaneCheck,
  messageReadControlsCheck,
  messageProduceCheck,
  messageMaskingCheck,
  topicWorkspaceCheck,
  consumerGroupStabilityCheck,
  schemaRegistrySummaryCheck,
  failures,
  consoleErrors,
};
const issues = [];
const expectedNavigationLabels = [
  "Overview", "Brokers", "Topics & Messages", "Consumer Groups", "Reassignments", "Features",
  "ACLs", "Quotas", "SCRAM", "Schema Registry", "ksqlDB", "Kafka Connect", "Clusters", "Connection Materials", "Users",
  "Audit", "Operations", "Settings",
];
if (navigationLabels.join("\u0000") !== expectedNavigationLabels.join("\u0000")) {
  issues.push(`unexpected navigation items: ${navigationLabels.join(", ")}`);
}
for (const mode of ["TLS", "Kerberos"]) {
  const dialog = dialogs.find((item) => item.screen === "Connection Materials" && item.action === `${mode} Add`);
  if (!dialog || dialog.contentFields !== 1 || dialog.pathFields !== 0) issues.push(`Connection Materials ${mode}: write-only file dialog is incomplete or exposes a path field`);
}
for (const screen of screens) {
  if (screen.connectionStatus === "Not checked" || screen.connectionStatus === "Checking") {
    issues.push(`${screen.navigation}: active cluster connection remains ${screen.connectionStatus}`);
  }
  if (!screen.title) issues.push(`${screen.navigation}: missing title`);
  if (screen.firstRow?.startsWith("Loading ")) issues.push(`${screen.navigation}: resource remained in loading state`);
  if (screen.horizontalOverflow) issues.push(`${screen.navigation}: document horizontal overflow`);
  if (screen.navigation !== "Users" && screen.userSummaryCount > 0) issues.push(`${screen.navigation}: stale Users summary leaked into the details pane`);
  if (screen.sessionRefreshIntervalMs < 5000 || screen.sessionRefreshIntervalMs > 60000) issues.push(`${screen.navigation}: session refresh interval ${screen.sessionRefreshIntervalMs}ms is outside 5-60 seconds`);
  if (screen.actionBar.includes("Change cluster")) issues.push(`${screen.navigation}: obsolete Change cluster action`);
  const explicitSortableHeaders = { Operations: 1, "Consumer Groups": 5, "Schema Registry": 1, ksqlDB: 4, "Kafka Connect": 4, Audit: 1 };
  const expectedSortableHeaders = explicitSortableHeaders[screen.navigation] ?? screen.headers.length;
  if (screen.sortableHeaders !== expectedSortableHeaders) {
    issues.push(`${screen.navigation}: expected ${expectedSortableHeaders} sortable headers, got ${screen.sortableHeaders}`);
  }
  if (screen.pageSize !== "25") issues.push(`${screen.navigation}: default page size is not 25`);
  if (!screen.pageStatus?.startsWith("Page ")) issues.push(`${screen.navigation}: missing pagination status`);
}
const consumerGroupsScreen = screens.find((screen) => screen.navigation === "Consumer Groups");
if (!consumerGroupsScreen?.headers.includes("Total lag")) issues.push("Consumer Groups: missing batch Total lag column");
issues.push(...validateClusterUI({ screens, dialogs, offlineCheck }));
if (failures.length > 0) issues.push(`${failures.length} unexpected HTTP failures`);
if (consoleErrors.length > 0) issues.push(`${consoleErrors.length} console errors`);
if (fixtureCleanupErrors.length > 0) issues.push(`${fixtureCleanupErrors.length} mutation fixture cleanup errors`);
for (const fixture of fixtureResults.filter((item) => !(item.name === "SCRAM" && (item.result?.operation?.status ?? item.result?.status) === "failed"))) {
  const status = fixture.result?.operation?.status ?? fixture.result?.status ?? "";
  if (status === "outcome_unknown" && fixture.result?.outcome_unknown_confirmed_by_broker_state === true) continue;
  if (fixture.name === "SCRAM" && status === "outcome_unknown" && fixture.result?.metadata_absent_after_timeout === true) continue;
  if (status !== "succeeded" && status !== "reconciled") {
    issues.push(`${fixture.name} fixture ended in ${status || "an unknown status"}`);
  }
}
for (const fixtureName of ["SCRAM"]) {
  const fixture = fixtureResults.find((item) => item.name === fixtureName);
  const status = fixture?.result?.operation?.status ?? fixture?.result?.status;
  if (status === "failed") {
    const code = fixture?.result?.error_code ?? fixture?.result?.operation?.error_message;
    const accepted = ["unsupported_by_cluster"];
    if (!accepted.includes(code)) issues.push(`${fixtureName} fixture failed with ${code || "no typed error"}`);
  }
}
for (const dialog of mutationDialogs.filter((item) => !item.disabled)) {
  if (!dialog.contextLabels.includes("Cluster")) issues.push(`${dialog.screen} ${dialog.action}: dialog context is missing Cluster`);
  if (!dialog.contextLabels.includes("Capability")) issues.push(`${dialog.screen} ${dialog.action}: dialog context is missing Capability`);
  if (!dialog.contextLabels.some((label) => label === "Cluster policy" || label === "Policy")) {
    issues.push(`${dialog.screen} ${dialog.action}: dialog context is missing readonly policy`);
  }
  if (dialog.dialogOverflow) issues.push(`${dialog.screen} ${dialog.action}: dialog overflows the viewport`);
  if ((dialog.dialogMetrics?.titleRightGap ?? 0) > 2) issues.push(`${dialog.screen} ${dialog.action}: dialog title leaves a ${dialog.dialogMetrics.titleRightGap}px right gap`);
  if ((dialog.dialogMetrics?.actionsRightGap ?? 0) > 2) issues.push(`${dialog.screen} ${dialog.action}: dialog actions leave a ${dialog.dialogMetrics.actionsRightGap}px right gap`);
  if (dialog.topicOverridesLayout && (dialog.topicOverridesLayout.captionLines > 1 || dialog.topicOverridesLayout.inputWidth < dialog.topicOverridesLayout.fieldWidth - 2)) issues.push(`${dialog.screen} ${dialog.action}: additional overrides field is unnecessarily narrow`);
}
if (paginationCheck.secondStatus && !paginationCheck.secondStatus.startsWith("Page 2 of ")) {
  issues.push(`Audit: next page produced ${paginationCheck.secondStatus}`);
}
if (paginationCheck.visibleRows > 25) issues.push(`Audit: page renders ${paginationCheck.visibleRows} rows, expected at most 25`);
if (paginationCheck.sortedStatus && !paginationCheck.sortedStatus.startsWith("Page 1 of ")) {
  issues.push(`Audit: sorting did not reset pagination (${paginationCheck.sortedStatus})`);
}
if (paginationCheck.sortDirection && paginationCheck.sortDirection !== "ascending") {
  issues.push(`Audit: first sort direction is ${paginationCheck.sortDirection}, expected ascending`);
}
if (largeDatasetCheck && (!largeDatasetCheck.selectionStable || !largeDatasetCheck.focusStable || !largeDatasetCheck.scrollStable || !largeDatasetCheck.assignmentStable || !largeDatasetCheck.inlineActionPlacement || !largeDatasetCheck.clusterSelectionAvailable || !largeDatasetCheck.detailsInformationOnly || !largeDatasetCheck.inlineToggleStable || !largeDatasetCheck.responsive)) issues.push(`Users: large dataset check failed ${JSON.stringify(largeDatasetCheck)}`);
if (!accessWorkspaceCheck.onlyUsersNavigation || !accessWorkspaceCheck.individualUserActionsOnly || !accessWorkspaceCheck.conciseDirectoryFilters || !accessWorkspaceCheck.rolesAndGroupsMode || !accessWorkspaceCheck.toolbarInActionBar || !accessWorkspaceCheck.workspaceBeforeTable || !accessWorkspaceCheck.managementActionsInWorkspace || !accessWorkspaceCheck.detailsInformationOnly || !accessWorkspaceCheck.roleBindingsVisible || accessWorkspaceCheck.legacyCapabilityEditorCount !== 0 || accessWorkspaceCheck.legacyCapabilityTextCount !== 0) issues.push(`Users: access workspace layout or legacy controls are invalid ${JSON.stringify(accessWorkspaceCheck)}`);
if (!detailsPaneCheck.collapsed || !detailsPaneCheck.preferenceSaved || !detailsPaneCheck.restoredAfterReload || !detailsPaneCheck.expandedAgain || !detailsPaneCheck.compactUsesFullWidth || !detailsPaneCheck.visibleAcrossWidths) issues.push(`Layout: details pane preference failed ${JSON.stringify(detailsPaneCheck)}`);
if (!messageReadControlsCheck.skipped && (!messageReadControlsCheck.controlsVisible || !messageReadControlsCheck.cancelEnabledDuringRead || !messageReadControlsCheck.cancelStopsRead || !messageReadControlsCheck.localSearchIncludesHeaders || !messageReadControlsCheck.virtualizedTable || !messageReadControlsCheck.unambiguousLimits || !messageReadControlsCheck.rawAvroPreferenceSaved || !messageReadControlsCheck.rawAvroQueryApplied || !messageReadControlsCheck.serverFilterPreferenceSaved || !messageReadControlsCheck.serverFilterQueryApplied)) issues.push(`Messages: bounded read controls failed ${JSON.stringify(messageReadControlsCheck)}`);
if (!messageProduceCheck.skipped && (!messageProduceCheck.disabledBeforePreview || !messageProduceCheck.enabledAfterPreview || !messageProduceCheck.invalidatedAfterEdit || !messageProduceCheck.schemaApplied || !messageProduceCheck.templateSaved || !messageProduceCheck.templateRestored || !messageProduceCheck.timestampDefaulted || !messageProduceCheck.timestampEditable)) issues.push(`Messages: produce editor failed ${JSON.stringify(messageProduceCheck)}`);
if (!messageMaskingCheck.skipped && (!messageMaskingCheck.formFirst || !messageMaskingCheck.previewRequired || !messageMaskingCheck.confirmationRequired)) issues.push(`Messages: masking editor failed ${JSON.stringify(messageMaskingCheck)}`);
if (Object.values(topicWorkspaceCheck).some((value) => !value)) issues.push(`Topics: unified workspace failed ${JSON.stringify(topicWorkspaceCheck)}`);
if (!consumerGroupStabilityCheck.rowNodePreserved || !consumerGroupStabilityCheck.focusPreserved || !consumerGroupStabilityCheck.connectAssignmentOpaque || consumerGroupStabilityCheck.lagUnavailableObserved || consumerGroupStabilityCheck.maxLongTaskMs > 200) issues.push(`Consumer Groups: watcher refresh caused UI instability ${JSON.stringify(consumerGroupStabilityCheck)}`);
if (!schemaRegistrySummaryCheck.skipped && (!schemaRegistrySummaryCheck.schemaType || !schemaRegistrySummaryCheck.latest || !schemaRegistrySummaryCheck.versions || !schemaRegistrySummaryCheck.compatibility || !schemaRegistrySummaryCheck.references)) issues.push(`Schema Registry: subject summary is incomplete ${JSON.stringify(schemaRegistrySummaryCheck)}`);
if (!schemaRegistrySummaryCheck.skipped && (!schemaRegistrySummaryCheck.versionHistory || !schemaRegistrySummaryCheck.canonicalHighlight || !schemaRegistrySummaryCheck.sideBySide || !schemaRegistrySummaryCheck.unifiedDiff || !schemaRegistrySummaryCheck.viewPreferenceSaved || !schemaRegistrySummaryCheck.idLookup || !schemaRegistrySummaryCheck.reverseNavigation || !schemaRegistrySummaryCheck.editorJSONHighlight || !schemaRegistrySummaryCheck.editorProtoHighlight || !schemaRegistrySummaryCheck.referenceForm || !schemaRegistrySummaryCheck.previewGated)) issues.push(`Schema Registry: workspace/editor preview is incomplete ${JSON.stringify(schemaRegistrySummaryCheck)}`);
if (!ksqlEditorCheck.commonStyle || !ksqlEditorCheck.editorVisible || !ksqlEditorCheck.lineNumbersVisible || ksqlEditorCheck.highlightedKeywords < 3 || !ksqlEditorCheck.formatVisible || !ksqlEditorCheck.twoTabs || !ksqlEditorCheck.unsavedMarker || !ksqlEditorCheck.restoredTabs || !ksqlEditorCheck.revisionHistory || !ksqlEditorCheck.keyboardNewTab || !ksqlEditorCheck.clusterScopedStorage || !ksqlEditorCheck.historyOptInDefaultOff || !ksqlEditorCheck.optInHistoryRecorded || !Object.values(ksqlEditorCheck.pullResult ?? {}).every(Boolean) || !Object.values(ksqlEditorCheck.pushResult ?? {}).every(Boolean) || !Object.values(ksqlEditorCheck.createWizard ?? {}).every(Boolean) || !Object.values(ksqlEditorCheck.endpointIsolation ?? {}).every(Boolean)) issues.push(`ksqlDB: SQL workspace is incomplete ${JSON.stringify(ksqlEditorCheck)}`);
for (const action of ["Create connector", "Replace config", "Pause", "Resume", "Stop", "Restart", "Restart task", "Delete"]) if (!kafkaConnectCheck.actions.includes(action)) issues.push(`Kafka Connect: missing ${action} action`);
if (!kafkaConnectCheck.commonStyle || !kafkaConnectCheck.pluginSelector || kafkaConnectCheck.pluginOptions < 2 || !kafkaConnectCheck.tasksField || kafkaConnectCheck.typedPluginFields < 1 || kafkaConnectCheck.propertyRows !== 1 || kafkaConnectCheck.jsonOnlyEditorCount !== 0 || !kafkaConnectCheck.advancedJSONCollapsed || !kafkaConnectCheck.validation || !kafkaConnectCheck.confirmation) issues.push(`Kafka Connect: form-first create dialog is incomplete ${JSON.stringify(kafkaConnectCheck)}`);
if (brokerPaginationCheck.actions.some((action) => action === "Previous" || action === "Next")) issues.push("Brokers Configs: action bar duplicates table pagination");
if (!brokerPaginationCheck.paginationVisible) issues.push("Brokers Configs: shared table pagination is not visible");
if (!brokerPaginationCheck.initialStatus?.startsWith("Page 1")) issues.push(`Brokers Configs: initial pagination status is ${brokerPaginationCheck.initialStatus}`);
if (!brokerPaginationCheck.nextDisabled && !brokerPaginationCheck.secondStatus.startsWith("Page 2 of ")) issues.push(`Brokers Configs: shared Next did not load Page 2 (${brokerPaginationCheck.secondStatus})`);
for (const transfer of transferChecks) {
  if (!transfer.importVisible || !transfer.exportVisible) issues.push(`${transfer.screen}: Import/Export actions are missing`);
  if (!transfer.documentValid) issues.push(`${transfer.screen}: exported document does not match ${transfer.format} version 1`);
}
report.issues = issues;
await writeFile(path.join(outputDir, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
await browser.close();

console.log(JSON.stringify(report, null, 2));
if (issues.length > 0) process.exitCode = 1;
