import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const checked = new Date().toISOString();
const broker = (id, leaders, replicas, lagging) => ({
  id, addr: `kafka-${id}:9092`, host: `kafka-${id}`, port: "9092", controller: id === 1,
  connected: true, status_stale: false, latency_available: true, latency_ms: id,
  response_queue: 0, metrics_available: true, metrics_checked_at: checked,
  log_directory_count: 1, replica_count: replicas, lagging_replica_count: lagging,
  future_replica_count: 0, total_offset_lag: lagging * 5, max_offset_lag: lagging * 5,
  replica_size_bytes: 1024, total_bytes: 4096, usable_bytes: 2048,
  leadership_available: true, leader_count: leaders, preferred_leader_count: Math.max(0, leaders - 1), leadership_checked_at: checked,
});

await page.route("**/api/v1/brokers", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: checked, brokers: [broker(1, 8, 12, 1), broker(2, 2, 4, 0)], controller_id: 1, total: 2 }) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: checked, broker_count: 2, features: [], api_versions: [] }) }));
await page.route("**/api/v1/brokers/refresh", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: checked, status: "scheduled" }) }));

try {
  await openScreen("Brokers");
  await page.locator("#topics-body tr").filter({ hasText: "kafka-1:9092" }).click();
  const headers = await page.locator("#topics-body").locator("xpath=ancestor::table/thead").textContent();
  const details = await page.locator("#details-list").textContent();
  const leaderCellTitle = await page.locator("#topics-body tr").first().locator("td").nth(5).getAttribute("title");
  const result = {
    leaderColumn: headers?.includes("Leaders"),
    laggingColumn: headers?.includes("Lagging"),
    persistedLeadership: details?.includes("Partition leaders") && details.includes("Preferred leaders") && details.includes("Leadership checked"),
    replicaDiagnostics: details?.includes("Replica skew") && details.includes("Replica offset lag"),
    skewVisible: leaderCellTitle?.includes("cluster average"),
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Broker diagnostic check failed: ${JSON.stringify({ result, headers, details, leaderCellTitle })}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
