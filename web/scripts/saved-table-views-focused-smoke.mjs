import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const now = () => new Date().toISOString();
await page.route("**/api/v1/topics?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topics: [
  { name: "orders.created", partitions: 3, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" },
  { name: "payments.created", partitions: 2, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" },
], total: 2 }) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 1, features: [], api_versions: [] }) }));

try {
  await openScreen("Topics & Messages");
  await page.getByRole("button", { name: "Views", exact: true }).click();
  const dialog = page.locator("#saved-table-view-dialog[open]");
  await dialog.locator("#saved-table-view-name").fill("Orders compact");
  await dialog.locator("#saved-table-view-filter").fill("orders");
  await dialog.locator("#saved-table-view-page-size").selectOption("50");
  await dialog.getByLabel("Replication", { exact: true }).uncheck();
  await dialog.getByRole("button", { name: "Save current", exact: true }).click();
  await dialog.getByText("Saved Orders compact", { exact: true }).waitFor();
  await dialog.getByRole("button", { name: "Apply", exact: true }).click();
  await page.locator("#topics-body tr").filter({ hasText: "orders.created" }).waitFor();

  const replicationHeader = page.locator("#topics-body").locator("xpath=ancestor::table/thead/tr/th").nth(2);
  const storageKeys = await page.evaluate(() => Object.keys(localStorage).filter((key) => key.startsWith("kafkamenu.table-views.v1:")));
  const result = {
    filterApplied: await page.locator("#topic-filter").inputValue() === "orders",
    rowsFiltered: await page.locator("#topics-body tr:not([hidden])").count() === 1,
    columnLayout: await replicationHeader.isHidden(),
    pageSize: await page.locator("#table-page-size").inputValue() === "50",
    principalClusterScreenScope: storageKeys.length === 1 && storageKeys[0].endsWith(":topics") && !storageKeys[0].includes("anonymous"),
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Saved views check failed: ${JSON.stringify({ result, storageKeys })}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
