export async function checkMessageReadControls(page, openScreen) {
  await page.evaluate(() => localStorage.removeItem("kafkamenu.messages.raw-avro-mappings.v1"));
  await page.evaluate(() => localStorage.removeItem("kafkamenu.messages.server-filters.v1"));
  await openScreen("Topics & Messages");
  const read = page.locator("#screen-actions").getByRole("button", { name: "Messages", exact: true });
  if (await read.isDisabled()) return { controlsVisible: false, cancelEnabledDuringRead: false, cancelStopsRead: false, skipped: true };
  await read.click();
  await page.locator("#message-read-controls").waitFor({ state: "visible", timeout: 10000 });
  const cancel = page.locator("#message-read-cancel");
  let intercepted = false;
  const delayedRead = async (route) => {
    intercepted = true;
    await new Promise((resolve) => setTimeout(resolve, 5000));
    try {
      await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), messages: [], total: 0 }) });
    } catch {
      // The browser cancellation can close the intercepted request first.
    }
  };
  await page.route("**/api/v1/messages?**", delayedRead, { times: 1 });
  await page.locator("#message-read-load").click();
  try {
    await page.waitForFunction(() => !document.querySelector("#message-read-cancel")?.disabled, null, { timeout: 5000 });
  } catch (error) {
    const state = await page.locator("#message-read-controls").evaluate((node) => ({
      hidden: node.hidden, loadDisabled: node.querySelector("#message-read-load")?.disabled,
      cancelDisabled: node.querySelector("#message-read-cancel")?.disabled,
      topic: document.querySelector("#resource-select")?.value, status: document.querySelector("#status-text")?.textContent,
    }));
    throw new Error(`message read did not become cancellable: intercepted=${intercepted} state=${JSON.stringify(state)} cause=${error}`);
  }
  const cancelEnabledDuringRead = !await cancel.isDisabled();
  await cancel.click();
  await page.waitForFunction(() => document.querySelector("#message-read-cancel")?.disabled, null, { timeout: 5000 });
  const cancelStopsRead = await cancel.isDisabled() && !await page.locator("#message-live-tail").getAttribute("aria-pressed").then((value) => value === "true");
  await page.unroute("**/api/v1/messages?**", delayedRead);
  const localSearchIncludesHeaders = await checkLocalMessageSearch(page);
  const virtualizedTable = await checkVirtualizedMessageTable(page);
  const rawAvro = await checkRawAvroMapping(page);
  const serverFilters = await checkServerFilters(page);
  const readLimitLabel = (await page.locator("label:has(#message-read-limit)").textContent())?.trim() ?? "";
  const pageSizeLabel = (await page.locator("label[for='table-page-size']").textContent())?.trim() ?? "";
  const unambiguousLimits = readLimitLabel.startsWith("Read limit") && pageSizeLabel === "Page size" && await page.locator("#topic-filter").getAttribute("placeholder") === "Filter messages";
  return { controlsVisible: await page.locator("#message-read-controls").isVisible(), cancelEnabledDuringRead: intercepted && cancelEnabledDuringRead, cancelStopsRead, localSearchIncludesHeaders, virtualizedTable, unambiguousLimits, ...rawAvro, ...serverFilters, skipped: false };
}

async function checkVirtualizedMessageTable(page) {
  const topic = await page.locator("#resource-select").inputValue();
  const messages = Array.from({ length: 250 }, (_, offset) => ({ topic, partition: 0, offset, timestamp: new Date().toISOString(), timestamp_type: "create-time", compression: "none", key_present: false, value_present: true, key_size: 0, value_size: 2, value_base64: "e30=", key_encoding_hint: "null", value_encoding_hint: "json", headers: [], truncated: false }));
  const pageHandler = (route) => route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), total: messages.length, messages }) });
  await page.route("**/api/v1/messages?**", pageHandler);
  await page.locator("#message-read-load").click();
  await page.waitForFunction(() => document.querySelectorAll("#topics-body .message-virtual-spacer").length > 0);
  const renderedAtTop = await page.locator("#topics-body tr:not(.message-virtual-spacer):not(.message-expanded-row)").count();
  const table = page.locator(".main-panel .table-wrap");
  await table.evaluate((element) => { element.scrollTop = element.scrollHeight; element.dispatchEvent(new Event("scroll")); });
  await page.locator("#topics-body td").filter({ hasText: /^249$/ }).waitFor({ state: "attached", timeout: 5000 });
  const renderedAtBottom = await page.locator("#topics-body tr:not(.message-virtual-spacer):not(.message-expanded-row)").count();
  await table.evaluate((element) => { element.scrollTop = 0; element.dispatchEvent(new Event("scroll")); });
  await page.unroute("**/api/v1/messages?**", pageHandler);
  return renderedAtTop < 100 && renderedAtBottom < 100;
}

async function checkLocalMessageSearch(page) {
  const topic = await page.locator("#resource-select").inputValue();
  let calls = 0;
  const filteredPage = (route) => { calls += 1; return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ server_time: new Date().toISOString(), total: 1, messages: [{ topic, partition: 0, offset: 77, timestamp: new Date().toISOString(), timestamp_type: "create-time", compression: "none", key_present: false, value_present: true, key_size: 0, value_size: 2, value_base64: "e30=", key_encoding_hint: "null", value_encoding_hint: "json", headers: [{ key: "trace", value_present: true, value_size: 10, value_base64: "dHJhY2Utd2VzdA==" }], truncated: false }] }) }); };
  await page.route("**/api/v1/messages?**", filteredPage);
  await page.locator("#message-read-load").click();
  const offsetCell = page.locator("#topics-body td").filter({ hasText: /^77$/ });
  try { await offsetCell.waitFor({ timeout: 5000 }); }
  catch (cause) {
    const view = await page.locator("#topics-body").evaluate((element) => ({ text: element.textContent, html: element.innerHTML, status: document.querySelector("#status-text")?.textContent, filter: document.querySelector("#topic-filter")?.value }));
    throw new Error(`local message search fixture did not render: calls=${calls} topic=${topic} view=${JSON.stringify(view)} cause=${cause}`);
  }
  await page.locator("#topic-filter").fill("trace-west");
  const matched = await offsetCell.isVisible();
  await page.locator("#topic-filter").fill("");
  await page.unroute("**/api/v1/messages?**", filteredPage);
  return matched;
}

async function checkRawAvroMapping(page) {
  const topic = await page.locator("#resource-select").inputValue();
  await page.getByRole("button", { name: "Raw Avro mappings", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Raw Avro mappings" });
  await dialog.getByLabel("Topic pattern").fill(`^${topic.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`);
  await dialog.getByLabel("Subject", { exact: true }).last().fill("smoke-raw-value");
  await dialog.getByLabel("Version", { exact: true }).last().fill("1");
  const requestPromise = page.waitForRequest((request) => request.url().includes("/api/v1/messages?") && request.url().includes("raw_value_subject=smoke-raw-value"));
  await dialog.getByRole("button", { name: "Save mapping", exact: true }).click();
  const request = await requestPromise;
  const url = new URL(request.url());
  const preferenceSaved = await page.evaluate(() => JSON.parse(localStorage.getItem("kafkamenu.messages.raw-avro-mappings.v1") ?? "[]").length === 1);
  const queryApplied = url.searchParams.get("raw_avro_topic_pattern")?.startsWith("^") === true && url.searchParams.get("raw_value_version") === "1";
  await page.evaluate(() => localStorage.removeItem("kafkamenu.messages.raw-avro-mappings.v1"));
  return { rawAvroPreferenceSaved: preferenceSaved, rawAvroQueryApplied: queryApplied };
}

async function checkServerFilters(page) {
  await page.getByRole("button", { name: "Server filters", exact: true }).click();
  const dialog = page.getByRole("dialog", { name: "Server message filters" });
  await dialog.getByLabel("Key contains").fill("customer-42");
  const requestPromise = page.waitForRequest((request) => request.url().includes("/api/v1/messages?") && request.url().includes("filter_key=customer-42"));
  await dialog.getByRole("button", { name: "Apply filters", exact: true }).click();
  const request = await requestPromise;
  const preferenceSaved = await page.evaluate(() => JSON.parse(localStorage.getItem("kafkamenu.messages.server-filters.v1") ?? "{}").key === "customer-42");
  const queryApplied = new URL(request.url()).searchParams.get("filter_key") === "customer-42";
  await page.getByRole("button", { name: "Server filters: active", exact: true }).click();
  await page.getByRole("dialog", { name: "Server message filters" }).getByRole("button", { name: "Clear", exact: true }).click();
  await page.waitForFunction(() => JSON.parse(localStorage.getItem("kafkamenu.messages.server-filters.v1") ?? "{}").key === "");
  return { serverFilterPreferenceSaved: preferenceSaved, serverFilterQueryApplied: queryApplied };
}
