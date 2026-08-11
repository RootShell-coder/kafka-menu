import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const now = () => new Date().toISOString();
let previewRequest = null;

const group = { group_id: "orders-worker", state: "Empty", protocol_type: "consumer", protocol: "range", members: 1, lag_available: true, offset_count: 1, total_lag: 8 };
await page.route("**/api/v1/consumer-groups?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), groups: [group], total: 1 }) }));
await page.route("**/api/v1/consumer-groups/orders-worker", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), group: { ...group, coordinator_id: 1, coordinator_address: "kafka:9092", member_details: [{ member_id: "member-1", client_id: "orders-client", client_host: "/127.0.0.1", assignments: [{ topic: "orders", partitions: [0] }] }] } }) }));
await page.route("**/api/v1/consumer-groups/orders-worker/offsets?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), offsets: [{ group_id: "orders-worker", topic: "orders", partition: 0, current: 17, log_end: 25, lag: 8 }], total: 1 }) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 1, features: [{ name: "consumer_group.offset_delete", supported: true, api_key: 47, api_name: "OffsetDelete", minimum_api_version: 0, supported_brokers: 1, total_brokers: 1 }], api_versions: [] }) }));
await page.route("**/api/v1/consumer-groups/orders-worker/offset-delete/preview", async (route) => {
  previewRequest = route.request().postDataJSON();
  await route.fulfill({ contentType: "application/json", body: JSON.stringify({ group_id: "orders-worker", topic: "orders", partition: 0, current: 17, log_end: 25, lag: 8, preview_token: "signed-preview", expires_at: now(), confirmation: "DELETE OFFSET orders-worker orders:0" }) });
});

try {
  await openScreen("Consumer Groups");
  await page.locator("#topics-body tr").filter({ hasText: "orders-worker" }).click();
  await page.getByText("Lag timeline", { exact: true }).waitFor();
  const details = await page.locator("#details-list").textContent();
  await page.getByRole("button", { name: "Delete offset", exact: true }).click();
  const dialog = page.locator("#consumer-group-dialog[open]");
  await dialog.locator('input[value="orders:0"]').check();
  await dialog.getByRole("button", { name: "Preview", exact: true }).click();
  await dialog.getByText(/committed 17, log end 25, lag 8/).waitFor();

  const result = {
    lagTimeline: details?.includes("Lag timeline") && details.includes("session samples"),
    assignment: details?.includes("orders-client") && details.includes("orders:0"),
    stalledState: details?.includes("Stalled partitions"),
    signedDeletePreview: previewRequest?.topic === "orders" && previewRequest?.partition === 0,
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Consumer group insight check failed: ${JSON.stringify({ result, details, previewRequest })}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
