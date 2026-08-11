import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const endpoints = [
  endpoint("connect-a", "Connect A", true),
  endpoint("connect-b", "Connect B", false),
];
let selectedID = "connect-a";
const selections = [];
let offsetPreviewBody = null;
let offsetApplyBody = null;
let configPreviewBody = null;
let configApplyBody = null;
let pluginInstallPreviewBody = null;
let pluginInstallApplyBody = null;
let endpointLoads = 0;
let pluginLoads = 0;
let workerLoads = 0;

const { browser, page, openScreen } = await openRootSmokePage();
await page.route("**/api/v1/platform/endpoints?kind=kafka_connect", async (route) => {
  endpointLoads++;
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(),
    endpoints: endpoints.map((item) => ({ ...item, selected: item.id === selectedID })),
  }) });
});
await page.route("**/api/v1/platform/endpoints/*/select", async (route) => {
  selectedID = decodeURIComponent(new URL(route.request().url()).pathname.split("/").at(-2));
  selections.push(selectedID);
  const selected = endpoints.find((item) => item.id === selectedID);
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ ...selected, selected: true }) });
});
await page.route("**/api/v1/kafka-connect/connectors?*", async (route) => {
  const selected = endpoints.find((item) => item.id === selectedID);
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), endpoint_id: selected.id, endpoint_name: selected.name,
    connectors: [{ name: `orders-${selected.id}`, type: "source", state: selected.id === "connect-b" ? "STOPPED" : "RUNNING", lifecycle: selected.id === "connect-b" ? "stopped" : "healthy", failed_task_count: 0, worker: `${selected.id}:8083`, endpoint_id: selected.id, endpoint_name: selected.name, tasks: [{ id: 0, state: "RUNNING", failed: false, worker: `${selected.id}:8083`, log_url: `https://logs.example/connect/orders-${selected.id}/task/0` }] }],
    total: 1,
  }) });
});
await page.route("**/api/v1/kafka-connect/plugins", async (route) => {
  pluginLoads++;
  const selected = endpoints.find((item) => item.id === selectedID);
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), endpoint_id: selected.id, endpoint_name: selected.name, plugins: [{ class: "DemoSource", type: "source", version: "1.0" }] }) });
});
await page.route("**/api/v1/kafka-connect/worker", async (route) => {
  workerLoads++;
  const selected = endpoints.find((item) => item.id === selectedID);
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), endpoint_id: selected.id, endpoint_name: selected.name, endpoint_state: "online",
    info: { version: selected.id === "connect-a" ? "3.6.0" : "4.0.0", commit: "fixture", kafka_cluster_id: `cluster-${selected.id}` },
    capabilities: { connector_plugins: "supported", config_validation: "supported", connector_topics: "supported", connector_offsets: "supported", stop_connector: "supported", source: "worker_version" },
  }) });
});
await page.route("**/api/v1/kafka-connect/connectors/draft/validate", async (route) => {
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    name: "DemoSource", error_count: 0, errors: {}, definitions: [
      { name: "connector.class", type: "STRING", required: true, importance: "HIGH", display_name: "Connector class", group: "Common" },
      { name: "tasks.max", type: "INT", required: true, importance: "HIGH", display_name: "Maximum tasks", group: "Common" },
      { name: "database.password", type: "PASSWORD", required: false, importance: "HIGH", display_name: "Database password", group: "Connection" },
    ],
  }) });
});
await page.route("**/api/v1/kafka-connect/connectors/orders-connect-b/offsets", async (route) => {
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), connector: "orders-connect-b", endpoint_id: "connect-b", endpoint_name: "Connect B", total: 1,
    offsets: [{ partition: [{ name: "partition", type: "number", value: "9007199254740993" }], offset: [{ name: "position", type: "number", value: "10" }] }],
  }) });
});
await page.route("**/api/v1/kafka-connect/connectors/orders-connect-b/offsets/preview", async (route) => {
  offsetPreviewBody = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), connector: "orders-connect-b", action: offsetPreviewBody.action,
    current: [{ partition: [{ name: "partition", type: "number", value: "9007199254740993" }], offset: [{ name: "position", type: "number", value: "10" }] }], current_total: 1,
    requested: offsetPreviewBody.offsets, confirmation: "ALTER OFFSETS orders-connect-b", preview_token: "signed-preview", expires_at: new Date(Date.now() + 300000).toISOString(),
  }) });
});
await page.route("**/api/v1/kafka-connect/connectors/orders-connect-b/offsets/apply", async (route) => {
  offsetApplyBody = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ status: "succeeded" }) });
});
await page.route("**/api/v1/kafka-connect/connectors/orders-connect-b/config/preview", async (route) => {
  configPreviewBody = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), connector: "orders-connect-b",
    diff: { added: ["topic"], changed: ["tasks.max"], removed: [], preserved_secret_keys: ["database.password"], unchanged_count: 1 },
    validation: { name: "DemoSource", error_count: 0, errors: {}, definitions: [] },
    confirmation: "orders-connect-b", preview_token: "signed-config-preview", expires_at: new Date(Date.now() + 300000).toISOString(), can_apply: true,
  }) });
});
await page.route("**/api/v1/kafka-connect/connectors/orders-connect-b/config", async (route) => {
  configApplyBody = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ status: "succeeded" }) });
});
const managedPlugins = [
  { owner: "acme", name: "jdbc-source", version: "2.0.0", title: "JDBC Source", install_coordinate: "acme/jdbc-source:2.0.0", installed: true, installed_version: "2.0.0" },
];
await page.route("**/api/v1/kafka-connect/catalog?*", async (route) => {
  const query = new URL(route.request().url()).searchParams;
  const term = (query.get("filter") ?? "").toLowerCase();
  const plugins = managedPlugins.filter((plugin) => !term || `${plugin.title} ${plugin.name}`.toLowerCase().includes(term));
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), plugins, total: plugins.length }) });
});
await page.route("**/api/v1/kafka-connect/catalog/*/*", async (route) => {
  const parts = new URL(route.request().url()).pathname.split("/");
  const plugin = managedPlugins.find((item) => item.owner === parts.at(-2) && item.name === parts.at(-1));
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), plugin, versions: [{ version: plugin.version }],
    worker_version: "4.0.0", compatibility: "installed", compatibility_explanation: "Installed on selected worker",
  }) });
});
await page.route("**/api/v1/kafka-connect/catalog/acme/jdbc-source/install/preview?*", async (route) => {
  const requestURL = new URL(route.request().url());
  pluginInstallPreviewBody = {
    version: requestURL.searchParams.get("version"),
    contentType: route.request().headers()["content-type"],
    bytes: route.request().postDataBuffer()?.length ?? 0,
  };
  await new Promise((resolve) => setTimeout(resolve, 250));
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({
    server_time: new Date().toISOString(), plugin: managedPlugins[0], version: pluginInstallPreviewBody.version,
    coordinate: `acme/jdbc-source:${pluginInstallPreviewBody.version}`, endpoint_id: selectedID, installed_plugin_count: 3,
    confirmation: `INSTALL PLUGIN acme/jdbc-source:${pluginInstallPreviewBody.version}`, preview_token: "signed-plugin-preview",
    expires_at: new Date(Date.now() + 300000).toISOString(), restart_required: true, verification: "worker_plugin_list_after_restart",
  }) });
});
await page.route("**/api/v1/kafka-connect/catalog/acme/jdbc-source/install/apply", async (route) => {
  pluginInstallApplyBody = route.request().postDataJSON();
  await route.fulfill({ status: 202, contentType: "application/json", body: JSON.stringify({ success: true, created: true, operation_id: "plugin-install-operation", status: "running" }) });
});

try {
  await openScreen("Kafka Connect");
  const selector = page.getByLabel("Kafka Connect endpoint", { exact: true });
  await selector.waitFor();
  await page.waitForFunction(() => document.querySelector('select[aria-label="Kafka Connect endpoint"]')?.options.length === 2);
  const twoWorkers = await selector.locator("option").count() === 2;
  await selector.selectOption("connect-b");
  await page.locator("#topics-body tr").filter({ hasText: "orders-connect-b" }).waitFor();
  const details = await page.locator("#details-list").textContent();
  const taskLogLink = await page.locator('#details-list a[title="Open task logs"]').getAttribute("href");
  const connectorOwnership = await page.locator("#topics-body tr").filter({ hasText: "Connect B" }).count() === 1;
  await page.getByRole("button", { name: "Plugins", exact: true }).click();
  await page.locator("#topics-body tr").filter({ hasText: "JDBC Source" }).waitFor();
  const managedDetails = await page.locator("#details-list").textContent();
  await page.getByRole("button", { name: "Install from ZIP", exact: true }).click();
  const installDialog = page.locator("dialog.connect-plugin-install-dialog[open]");
  await installDialog.locator('input[name="owner"]').fill("acme");
  await installDialog.locator('input[name="plugin"]').fill("jdbc-source");
  await installDialog.locator('input[name="version"]').fill("1.0.0");
  await installDialog.locator('input[name="archive"]').setInputFiles({ name: "jdbc-source.zip", mimeType: "application/zip", buffer: Buffer.from("bounded-test-archive") });
  await installDialog.getByRole("button", { name: "Upload and preview", exact: true }).click();
  const uploadFeedback = await installDialog.getByRole("button", { name: "Uploading...", exact: true }).isDisabled() && await installDialog.locator("[data-upload-progress]").isVisible();
  await installDialog.getByText("Installation preview", { exact: true }).waitFor();
  await installDialog.locator("[data-plugin-confirmation]").fill("INSTALL PLUGIN acme/jdbc-source:1.0.0");
  await installDialog.getByRole("button", { name: "Install and restart worker", exact: true }).click();
  await installDialog.waitFor({ state: "detached" });
  await page.getByRole("button", { name: "Connectors", exact: true }).click();
  const stableConnectorRow = page.locator("#topics-body tr").filter({ hasText: "orders-connect-b" });
  await stableConnectorRow.waitFor();
  await stableConnectorRow.evaluate((row) => { row.dataset.smokeIdentity = "stable"; });
  const contextLoadsBeforeMutation = [endpointLoads, pluginLoads, workerLoads].join(":");
  await page.getByRole("button", { name: "Create connector", exact: true }).click();
  const editor = page.locator("dialog[open]");
  await editor.locator('select[name="plugin"]').selectOption("DemoSource");
  await editor.locator(".connect-field-group summary").filter({ hasText: "Connection" }).click();
  await editor.getByLabel("database.password", { exact: true }).fill("must-not-export");
  await editor.locator("details.connect-json-import summary").click();
  await editor.getByRole("button", { name: "Export sanitized JSON", exact: true }).click();
  const exportedJSON = await editor.locator('textarea[name="json-import"]').inputValue();
  const sanitizedJSONExport = exportedJSON.includes('"connector.class"') && !exportedJSON.includes("must-not-export") && !exportedJSON.includes("database.password");
  await editor.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.getByRole("button", { name: "Offsets", exact: true }).click();
  const offsetsDialog = page.locator("dialog.kafka-connect-offset-dialog[open]");
  await offsetsDialog.getByText("Offset 1", { exact: true }).waitFor();
  const preservedLargeNumber = await offsetsDialog.locator('[data-offset-fields="partition"] [data-field-value]').inputValue() === "9007199254740993";
  await offsetsDialog.locator('[data-offset-fields="offset"] [data-field-value]').fill("20");
  await offsetsDialog.getByRole("button", { name: "Preview altered offsets", exact: true }).click();
  await offsetsDialog.getByText("Alter preview", { exact: true }).waitFor();
  const coloredPreview = await offsetsDialog.locator(".connect-offset-preview .json-number").count() > 0;
  await offsetsDialog.locator("[data-offset-confirmation]").fill("ALTER OFFSETS orders-connect-b");
  await offsetsDialog.getByRole("button", { name: "Alter offsets", exact: true }).click();
  await offsetsDialog.waitFor({ state: "detached" });
  await page.getByRole("button", { name: "Replace config", exact: true }).click();
  const updateDialog = page.locator("dialog[open]");
  await updateDialog.locator('select[name="plugin"]').selectOption("DemoSource");
  await updateDialog.getByRole("button", { name: "Add property", exact: true }).click();
  await updateDialog.locator("[data-property-key]").fill("topic");
  await updateDialog.locator("[data-property-value]").fill("orders");
  await updateDialog.getByRole("button", { name: "Preview changes", exact: true }).click();
  await updateDialog.getByText("Configuration diff", { exact: true }).waitFor();
  const preservedWriteOnly = await updateDialog.locator(".connect-config-preview").getByText("database.password", { exact: true }).count() === 1 && !(await updateDialog.textContent()).includes("must-not-export");
  await updateDialog.locator(".connect-config-preview input").fill("orders-connect-b");
  await updateDialog.getByRole("button", { name: "Replace configuration", exact: true }).click();
  await updateDialog.waitFor({ state: "detached" });
  const connectorRowPreserved = await stableConnectorRow.getAttribute("data-smoke-identity") === "stable";
  const targetedStatusRefresh = [endpointLoads, pluginLoads, workerLoads].join(":") === contextLoadsBeforeMutation;
  const result = {
    twoWorkers,
    selectionPersisted: selections.at(-1) === "connect-b",
    connectorOwnership,
    workerInfo: details?.includes("4.0.0") && details.includes("cluster-connect-b"),
    capabilities: details?.includes("Connector offsets API") && details.includes("supported"),
    taskLogLink: taskLogLink === "https://logs.example/connect/orders-connect-b/task/0",
    lifecycle: details?.includes("Lifecycle") && details.includes("stopped") && details.includes("Failed tasks"),
    connectorRowPreserved,
    targetedStatusRefresh,
    managedPluginDetails: managedDetails?.includes("acme/jdbc-source:2.0.0") && managedDetails.includes("2.0.0") && managedDetails.includes("4.0.0"),
    pluginInstallPreview: pluginInstallPreviewBody?.version === "1.0.0" && pluginInstallPreviewBody?.contentType === "application/zip" && pluginInstallPreviewBody?.bytes > 0,
    uploadFeedback,
    pluginInstallApply: pluginInstallApplyBody?.version === "1.0.0" && pluginInstallApplyBody?.preview_token === "signed-plugin-preview" && pluginInstallApplyBody?.confirmation === "INSTALL PLUGIN acme/jdbc-source:1.0.0",
    pluginDrivenForm: sanitizedJSONExport,
    typedOffsets: preservedLargeNumber && offsetPreviewBody?.offsets?.[0]?.offset?.[0]?.value === "20",
    offsetPreview: coloredPreview && offsetPreviewBody?.action === "alter",
    offsetApply: offsetApplyBody?.preview_token === "signed-preview" && offsetApplyBody?.confirmation === "ALTER OFFSETS orders-connect-b" && offsetApplyBody?.offsets?.[0]?.partition?.[0]?.value === "9007199254740993",
    configDiff: preservedWriteOnly && configPreviewBody?.config?.topic === "orders",
    configApply: configApplyBody?.preview_token === "signed-config-preview" && configApplyBody?.confirmation === "orders-connect-b" && configApplyBody?.config?.topic === "orders" && !("database.password" in configApplyBody.config),
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Kafka Connect endpoint check failed: ${JSON.stringify(result)}`);
  console.log(JSON.stringify(result));
} finally {
  await browser.close();
}

function endpoint(id, name, isDefault) {
  return {
    id, name, kind: "kafka_connect", enabled: true, default: isDefault, selected: isDefault,
    request_timeout_ms: 10000, row_limit: 500, byte_limit: 33554432,
    health_status: "online", credentials_configured: false, task_log_links_configured: true,
  };
}
