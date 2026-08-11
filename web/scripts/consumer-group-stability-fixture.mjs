export async function checkConsumerGroupRefreshStability(page, openScreen) {
  await openScreen("Consumer Groups");
  const rows = page.locator("#topics-body tr[data-row-key]");
  await rows.first().waitFor({ state: "visible", timeout: 30000 });
  const selected = page.locator("#topics-body tr[data-row-key='kafkamenu-connect']");
  const target = await selected.count() ? selected : rows.first();
  await target.click();
  await target.focus();
  await target.evaluate((row) => { window.__kafkamenuConsumerRow = row; });
  await page.waitForFunction(() => {
    const row = document.querySelector("#topics-body tr.selected");
    return row?.lastElementChild?.textContent?.trim() !== "Unavailable";
  }, null, { timeout: 30000 });

  const observation = await page.evaluate(async () => {
    const durations = [];
    let lagUnavailableObserved = false;
    const observer = new PerformanceObserver((list) => durations.push(...list.getEntries().map((entry) => entry.duration)));
    observer.observe({ type: "longtask", buffered: false });
    const deadline = performance.now() + 6200;
    while (performance.now() < deadline) {
      const row = document.querySelector("#topics-body tr.selected");
      if (row?.lastElementChild?.textContent?.trim() === "Unavailable") lagUnavailableObserved = true;
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    observer.disconnect();
    return { maxLongTaskMs: Math.max(0, ...durations), lagUnavailableObserved };
  });
  const rowNodePreserved = await target.evaluate((row) => window.__kafkamenuConsumerRow === row);
  const focusPreserved = await target.evaluate((row) => document.activeElement === row);
  const detailsText = await page.locator("#details-pane").textContent();
  const connectAssignmentOpaque = !/insufficient data|decode assignment/i.test(detailsText ?? "");
  return { rowNodePreserved, focusPreserved, connectAssignmentOpaque, ...observation };
}
