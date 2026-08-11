import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const now = () => new Date().toISOString();

await page.route("**/api/v1/topics?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topics: [{ name: "orders.created", partitions: 1, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" }], total: 1 }) }));
await page.route("**/api/v1/topics/orders.created", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topic: { name: "orders.created", internal: false, partitions: [{ id: 0, leader: 1, leader_epoch: 1, replicas: [1], isr: [1], offline_replicas: [], oldest: 0, newest: 1 }], config_entries: [] } }) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 1, features: [], api_versions: [] }) }));
await page.route("**/api/v1/consumer-groups?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), groups: [{ group_id: "orders-worker", state: "Stable", protocol_type: "consumer", protocol: "range", members: 1, lag_available: true, offset_count: 1, total_lag: 0 }], total: 1 }) }));
await page.route("**/api/v1/consumer-groups/orders-worker", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), group: { group_id: "orders-worker", state: "Stable", protocol_type: "consumer", protocol: "range", members: 1, lag_available: true, offset_count: 1, total_lag: 0 } }) }));
await page.route("**/api/v1/consumer-groups/orders-worker/offsets?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), offsets: [{ group_id: "orders-worker", topic: "orders.created", partition: 0, current: 1, log_end: 1, lag: 0 }], total: 1 }) }));
await page.route("**/api/v1/platform/endpoints?kind=kafka_connect", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), endpoints: [{ id: "connect", name: "Connect", kind: "kafka_connect", selected: true, enabled: true, default: true, health_status: "online", request_timeout_ms: 10000, row_limit: 500, byte_limit: 1048576 }] }) }));
await page.route("**/api/v1/kafka-connect/connectors?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), connectors: [{ name: "orders-sink", type: "sink", state: "RUNNING", worker: "connect:8083", tasks: [], lifecycle: "healthy", failed_task_count: 0 }], total: 1 }) }));
await page.route("**/api/v1/kafka-connect/plugins", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), plugins: [] }) }));
await page.route("**/api/v1/kafka-connect/worker", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), endpoint_state: "online", capabilities: { connector_plugins: "supported", config_validation: "supported", connector_topics: "supported", connector_offsets: "supported", stop_connector: "supported", source: "fixture" } }) }));
await page.route("**/api/v1/kafka-connect/connectors/orders-sink/topics", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), connector: "orders-sink", topics: ["orders.created", "orders.retry"], total: 2 }) }));

try {
  await openScreen("Topics & Messages");
  await page.locator("#topics-body tr").filter({ hasText: "orders.created" }).click();
  await page.getByRole("button", { name: "Schemas", exact: true }).waitFor();
  await page.getByRole("button", { name: "Schemas", exact: true }).click();
  await page.waitForFunction(() => location.hash === "#/schema-registry");
  const topicToSchema = await page.locator("#topic-filter").inputValue() === "orders.created";

  await openScreen("Consumer Groups");
  await page.locator("#topics-body tr").filter({ hasText: "orders-worker" }).click();
  await page.getByRole("button", { name: "Kafka topic", exact: true }).waitFor();
  await page.getByRole("button", { name: "Kafka topic", exact: true }).click();
  await page.waitForFunction(() => location.hash === "#/topics");
  const groupToTopic = await page.locator("#topic-filter").inputValue() === "";

  await openScreen("Kafka Connect");
  await page.getByRole("button", { name: "Related topics", exact: true }).waitFor();
  await page.getByRole("button", { name: "Related topics", exact: true }).click();
  const chooser = page.locator("dialog.connector-topics-dialog[open]");
  await chooser.getByRole("button", { name: "orders.created", exact: true }).click();
  await page.waitForFunction(() => location.hash === "#/topics");
  const connectorToTopic = await page.locator("#topic-filter").inputValue() === "";

  const result = { topicToSchema, groupToTopic, connectorToTopic };
  if (!Object.values(result).every(Boolean)) throw new Error(`Context navigation check failed: ${JSON.stringify(result)}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
