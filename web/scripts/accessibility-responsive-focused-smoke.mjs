import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const now = () => new Date().toISOString();
await page.route("**/api/v1/topics?*", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topics: [
  { name: "a.topic", partitions: 1, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" },
  { name: "b.topic", partitions: 1, replication_factor: 1, internal: false, cleanup_policy: "delete", retention: "7d" },
], total: 2 }) }));
await page.route("**/api/v1/topics/a.topic", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topic: { name: "a.topic", internal: false, partitions: [], configs: {}, config_entries: [] } }) }));
await page.route("**/api/v1/topics/b.topic", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), topic: { name: "b.topic", internal: false, partitions: [], configs: {}, config_entries: [] } }) }));
await page.route("**/api/v1/brokers/features", (route) => route.fulfill({ contentType: "application/json", body: JSON.stringify({ server_time: now(), broker_count: 1, features: [], api_versions: [] }) }));

try {
  await openScreen("Topics & Messages");
  const rows = page.locator("#topics-body tr[tabindex='0']");
  await page.waitForFunction(() => document.querySelectorAll("#topics-body tr[tabindex='0']").length === 2);
  await rows.first().focus();
  await page.keyboard.press("ArrowDown");
  await page.waitForFunction(() => document.querySelector("#details-list")?.textContent?.includes("b.topic"));
  const keyboardRow = await page.locator(".screen-actions button", { hasText: "Overview" }).evaluate((button) => button.classList.contains("primary"));

  await page.locator(".skip-link").focus();
  const skipVisible = await page.locator(".skip-link").evaluate((link) => getComputedStyle(link).transform === "none" || link.getBoundingClientRect().top >= 0);
  const labelledDialogs = await page.evaluate(() => [...document.querySelectorAll("dialog")].every((dialog) => dialog.hasAttribute("aria-label") || Boolean(dialog.getAttribute("aria-labelledby") && document.getElementById(dialog.getAttribute("aria-labelledby")))));

  await page.setViewportSize({ width: 800, height: 700 });
  const detailsToggle = page.locator("#details-toggle");
  if ((await detailsToggle.getAttribute("aria-expanded")) === "false") await detailsToggle.click();
  const mobile = await page.evaluate(() => {
    const pane = document.querySelector("#details-pane");
    const main = document.querySelector(".main-panel");
    return {
      panePosition: pane ? getComputedStyle(pane).position : "",
      mainWidth: main?.getBoundingClientRect().width ?? 0,
      bodyOverflow: document.documentElement.scrollWidth > document.documentElement.clientWidth,
    };
  });
  await page.locator("#details-close").click();
  const persistedHidden = await page.evaluate(() => localStorage.getItem("kafkamenu.layout.details-collapsed") === "true" && document.querySelector("#details-pane")?.getAttribute("aria-hidden") === "true");

  const result = {
    keyboardRow,
    skipVisible,
    labelledDialogs,
    mobileDetailsOverlay: mobile.panePosition === "fixed" && mobile.mainWidth > 760,
    noPageOverflow: !mobile.bodyOverflow,
    detailsPreferenceAccessible: persistedHidden,
  };
  if (!Object.values(result).every(Boolean)) throw new Error(`Accessibility/responsive check failed: ${JSON.stringify({ result, mobile })}`);
  console.log(JSON.stringify(result));
} finally { await browser.close(); }
