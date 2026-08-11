import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page } = await openRootSmokePage();

await page.route("**/api/v1/topics?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: new Date().toISOString(), topics: [{ name: "orders.created", partitions: 3, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" }], total: 1,
}) }));
await page.route("**/api/v1/consumer-groups?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: new Date().toISOString(), groups: [{ group_id: "orders-worker", state: "Stable", protocol_type: "consumer", protocol: "range", members: 1, lag_available: true, offset_count: 1, total_lag: 0 }], total: 1,
}) }));
await page.route("**/api/v1/schema-registry/subjects?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: new Date().toISOString(), subjects: [{ name: "orders-value", version_count: 1, schema_type: "AVRO", reference_count: 0 }], total: 1, endpoint_status: "online",
}) }));
await page.route("**/api/v1/kafka-connect/connectors?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: new Date().toISOString(), connectors: [{ name: "orders-sink", type: "sink", state: "RUNNING", worker: "connect:8083", tasks: [], lifecycle: "healthy", failed_task_count: 0 }], total: 1,
}) }));
await page.route("**/api/v1/ksqldb/objects?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: new Date().toISOString(), objects: [{ kind: "STREAM", name: "ORDERS_STREAM", topic: "orders.created" }], total: 1,
}) }));
await page.route("**/api/v1/access/principals?*", (route) => route.fulfill({ status: 403, contentType: "application/json", body: JSON.stringify({ error: { code: "access_denied", message: "denied" } }) }));

try {
  await page.keyboard.press("Control+K");
  const palette = page.locator("dialog.command-palette[open]");
  await palette.waitFor();
  const navigationCommand = await palette.getByRole("option").filter({ hasText: "Overview" }).count() === 1;
  await palette.getByRole("searchbox").fill("orders");
  await palette.getByText("permitted results").waitFor();
  const labels = await palette.getByRole("option").allTextContents();
  const resourceKinds = ["orders.created", "orders-worker", "orders-value", "orders-sink", "ORDERS_STREAM"].every((value) => labels.some((label) => label.includes(value)));
  const deniedUsersHidden = !labels.some((label) => label.includes("User"));
  await palette.getByRole("option").filter({ hasText: "orders.createdTopic" }).click();
  await page.waitForFunction(() => location.hash === "#/topics");
  const openedResource = await page.locator("#topic-filter").inputValue() === "orders.created";
  const result = { navigationCommand, resourceKinds, deniedUsersHidden, openedResource };
  if (!Object.values(result).every(Boolean)) throw new Error(`Command palette check failed: ${JSON.stringify({ result, labels })}`);
  console.log(JSON.stringify(result));
} finally {
  await browser.close();
}
