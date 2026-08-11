export async function checkTopicWorkspace(page, openScreen) {
  await openScreen("Topics & Messages");
  await page.locator("#screen-actions button", { hasText: /^Topics$/ }).click();
  const topicRow = page.locator("#topics-body tr:not(:has(.empty-cell))").first();
  await topicRow.waitFor({ state: "visible", timeout: 30000 });
  await topicRow.click();
  await page.locator("#screen-actions button", { hasText: /^Overview$/ }).waitFor({ state: "visible", timeout: 10000 });
  const unifiedRoute = !page.url().includes("#/messages");
  const overviewVisible = await hasHeaders(page, ["Property", "Value"]);

  await clickView(page, "Partitions");
  const partitionsVisible = await hasHeaders(page, ["Partition", "Leader", "Replicas", "Newest"]);
  await clickView(page, "Configuration");
  const configurationVisible = await hasHeaders(page, ["Name", "Value", "Source", "Editable"]);
  await clickView(page, "Messages");
  await page.locator("#message-read-controls").waitFor({ state: "visible", timeout: 30000 });
  const messagesVisible = await page.locator("#message-read-controls").isVisible();
  await clickView(page, "Consumer Groups");
  await page.waitForFunction(() => !(document.querySelector("#topics-body")?.textContent ?? "").startsWith("Loading"), null, { timeout: 30000 });
  const consumerGroupsVisible = await hasHeaders(page, ["Group", "State", "Members", "Total lag"]);
  await clickView(page, "Topics");
  const directoryRestored = await hasHeaders(page, ["Name", "Partitions", "Replication", "Retention"]);
  return { unifiedRoute, overviewVisible, partitionsVisible, configurationVisible, messagesVisible, consumerGroupsVisible, directoryRestored };
}

async function clickView(page, label) {
  await page.locator("#screen-actions button", { hasText: new RegExp(`^${label}$`) }).click();
  await page.waitForTimeout(100);
}

async function hasHeaders(page, expected) {
  try {
    await page.waitForFunction((labels) => {
      const headers = [...document.querySelectorAll("thead th")].map((header) => header.textContent?.trim());
      return labels.every((label) => headers.includes(label));
    }, expected, { timeout: 10000 });
    return true;
  } catch { return false; }
}
