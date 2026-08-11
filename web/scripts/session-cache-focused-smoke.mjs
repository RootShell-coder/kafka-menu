import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
let partitions = 1;
const now = () => new Date().toISOString();
await page.route("**/api/v1/topics?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: now(), total: 1, topics: [{ name: "cache.topic", partitions, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" }],
}) }));
await page.route("**/api/v1/topics/cache.topic", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({
  server_time: now(), topic: { name: "cache.topic", internal: false, partitions: [], configs: {}, config_entries: [] },
}) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 1, features: [], api_versions: [] }) }));

try {
  await openScreen("Topics & Messages");
  const row = page.locator("#topics-body tr[data-topic='cache.topic']");
  await row.waitFor();
  await page.evaluate(() => { window.__cacheSmokeRow = document.querySelector("#topics-body tr[data-topic='cache.topic']"); });

  await page.evaluate(() => window.dispatchEvent(new Event("kafkamenu:topics-changed")));
  await page.waitForFunction(() => Number(document.documentElement.dataset.sessionCacheHits) > 0);
  const stableNode = await page.evaluate(() => window.__cacheSmokeRow === document.querySelector("#topics-body tr[data-topic='cache.topic']"));

  partitions = 2;
  await page.evaluate(() => window.dispatchEvent(new Event("kafkamenu:topics-changed")));
  await page.waitForFunction(() => document.querySelector("#topics-body tr[data-topic='cache.topic']")?.children[1]?.textContent === "2");
  const result = await page.evaluate(() => ({
    stableNode: window.__cacheSmokeRow === document.querySelector("#topics-body tr[data-topic='cache.topic']"),
    changedCell: document.querySelector("#topics-body tr[data-topic='cache.topic']")?.children[1]?.textContent === "2",
    versioned: Number(document.documentElement.dataset.sessionCacheVersion) >= 2,
    weakEtag: document.documentElement.dataset.sessionCacheEtag?.startsWith("W/\"") === true,
    deltaObserved: Number(document.documentElement.dataset.sessionCacheDeltas) > 0,
    requestLatency: Number(document.documentElement.dataset.requestLatencyLastMs) >= 0,
    boundedCategory: document.documentElement.dataset.requestMetricResource === "brokers" || document.documentElement.dataset.requestMetricResource === "topics",
  }));
  result.stableNode &&= stableNode;
  if (!Object.values(result).every(Boolean)) throw new Error(`Session cache check failed: ${JSON.stringify(result)}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
