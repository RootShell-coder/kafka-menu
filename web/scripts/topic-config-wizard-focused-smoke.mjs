import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const now = () => new Date().toISOString();
let previewRequest = null;

await page.route("**/api/v1/topics?*", (route) => route.fulfill({
  contentType: "application/json",
  body: JSON.stringify({ server_time: now(), topics: [{ name: "orders.created", partitions: 3, replication_factor: 3, internal: false, cleanup_policy: "delete", retention: "60000" }], total: 1 }),
}));
await page.route("**/api/v1/topics/orders.created", (route) => route.fulfill({
  contentType: "application/json",
  body: JSON.stringify({
    server_time: now(),
    topic: {
      name: "orders.created",
      internal: false,
      partitions: [{ id: 0, leader: 1, leader_epoch: 1, replicas: [1, 2, 3], isr: [1, 2, 3], offline_replicas: [], oldest: 0, newest: 1 }],
      configs: {},
      config_entries: [
        { name: "cleanup.policy", value: "delete", source: "dynamic_topic_config", readonly: false, default: false, sensitive: false },
        { name: "retention.ms", value: "60000", source: "dynamic_topic_config", readonly: false, default: false, sensitive: false },
        { name: "min.insync.replicas", value: "1", source: "default_config", readonly: false, default: true, sensitive: false },
      ],
    },
  }),
}));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 3, features: [{ name: "topic.alter_config", supported: true, api_key: 33, api_name: "AlterConfigs", minimum_api_version: 0, supported_brokers: 3, total_brokers: 3 }], api_versions: [] }) }));
await page.route("**/api/v1/topics/orders.created/configs", async (route) => {
  previewRequest = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ operation_id: "preview-topic-config", status: "previewed", targets: [{ name: "orders.created", status: "previewed" }] }) });
});

try {
  await openScreen("Topics & Messages");
  await page.locator("#topics-body tr").filter({ hasText: "orders.created" }).click();
  await page.getByRole("button", { name: "Configuration", exact: true }).click();
  await page.getByRole("button", { name: "Edit configuration", exact: true }).click();
  const dialog = page.locator("#topic-mutation-dialog[open]");
  await dialog.waitFor();

  const inheritedHint = await dialog.locator('[data-topic-config-hint="min.insync.replicas"]').textContent();
  const currentOverrideLoaded = await dialog.locator("#topic-config-cleanup").inputValue() === "delete";
  await dialog.locator("#topic-config-cleanup").selectOption("compact");
  await dialog.locator('[data-topic-config-delete][value="retention.ms"]').check();
  await dialog.getByRole("button", { name: "Preview", exact: true }).click();
  await dialog.locator("#topic-config-diff:not([hidden])").waitFor();

  const diff = await dialog.locator("#topic-config-diff-list").textContent();
  const result = {
    inheritedSourceVisible: inheritedHint?.includes("Inherited") && inheritedHint.includes("default_config"),
    currentOverrideLoaded,
    validatedSet: previewRequest?.set?.["cleanup.policy"] === "compact",
    explicitDelete: previewRequest?.delete?.includes("retention.ms"),
    diffVisible: diff?.includes("cleanup.policy") && diff.includes("retention.ms") && diff.includes("Inherited broker default"),
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Topic config wizard check failed: ${JSON.stringify({ result, previewRequest, diff, inheritedHint })}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
