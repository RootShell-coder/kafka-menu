export async function installKSQLDBEndpointFixture(page) {
  const endpoints = [
    endpoint("ksql-primary", "Primary", true, 500, 8 * 1024 * 1024),
    endpoint("ksql-analytics", "Analytics", false, 25, 1024 * 1024),
  ];
  let selectedID = endpoints[0].id;
  await page.route("**/api/v1/platform/endpoints?kind=ksqldb", (route) => route.fulfill({
    contentType: "application/json",
    body: JSON.stringify({ server_time: new Date().toISOString(), endpoints: endpoints.map((item) => ({ ...item, selected: item.id === selectedID })) }),
  }));
  await page.route("**/api/v1/platform/endpoints/*/select", async (route) => {
    selectedID = decodeURIComponent(new URL(route.request().url()).pathname.split("/").at(-2));
    const selected = endpoints.find((item) => item.id === selectedID);
    if (!selected) return route.fulfill({ status: 404, contentType: "application/json", body: '{"error":{"message":"not found"}}' });
    await route.fulfill({ contentType: "application/json", body: JSON.stringify({ ...selected, selected: true }) });
  });
  return async () => {
    await page.unroute("**/api/v1/platform/endpoints?kind=ksqldb");
    await page.unroute("**/api/v1/platform/endpoints/*/select");
  };
}

export async function checkKSQLDBEndpointIsolation(page, primaryDialog) {
  const marker = "SELECT 'PRIMARY_ENDPOINT_DRAFT';";
  await primaryDialog.locator('textarea[name="sql"]').fill(marker);
  await primaryDialog.getByRole("button", { name: "Close", exact: true }).click();
  const selector = page.getByLabel("ksqlDB endpoint");
  const healthVisible = (await selector.locator("option").allTextContents()).every((label) => label.includes("online"));

  await selector.selectOption("ksql-analytics");
  await page.waitForFunction(() => document.querySelector('[aria-label="ksqlDB endpoint"]')?.value === "ksql-analytics");
  await page.getByRole("button", { name: "SQL editor", exact: true }).click();
  const analytics = page.locator("dialog.ksql-editor-dialog[open]");
  const analyticsIsolated = await analytics.locator('textarea[name="sql"]').inputValue() !== marker;
  const analyticsLimits = await analytics.locator("[data-row-limit]").getAttribute("max") === "25"
    && await analytics.locator("[data-row-limit]").inputValue() === "25"
    && await analytics.locator("[data-byte-limit]").inputValue() === "1048576";
  await analytics.locator('textarea[name="sql"]').fill("SELECT 'ANALYTICS_ENDPOINT_DRAFT';");
  await analytics.getByRole("button", { name: "Close", exact: true }).click();

  await selector.selectOption("ksql-primary");
  await page.waitForFunction(() => document.querySelector('[aria-label="ksqlDB endpoint"]')?.value === "ksql-primary");
  await page.getByRole("button", { name: "SQL editor", exact: true }).click();
  const restored = page.locator("dialog.ksql-editor-dialog[open]");
  const primaryRestored = await restored.locator('textarea[name="sql"]').inputValue() === marker;
  await restored.getByRole("button", { name: "Close", exact: true }).click();
  return { twoEndpoints: await selector.locator("option").count() === 2, healthVisible, analyticsIsolated, analyticsLimits, primaryRestored };
}

function endpoint(id, name, defaultEndpoint, rowLimit, byteLimit) {
  return {
    id, kind: "ksqldb", name, enabled: true, default: defaultEndpoint, selected: false,
    request_timeout_ms: defaultEndpoint ? 10000 : 3000, row_limit: rowLimit, byte_limit: byteLimit,
    health_status: "online", health_checked_at: "2026-07-16T12:00:00Z",
  };
}
