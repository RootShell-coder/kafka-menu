export async function checkKSQLDBPullResult(page, dialog) {
  await page.route("**/api/v1/ksqldb/pull-query", async (route) => {
    const request = route.request().postDataJSON();
    if (request.row_limit !== 100 || request.byte_limit !== 4194304) {
      throw new Error(`Unexpected pull limits: ${JSON.stringify(request)}`);
    }
    await route.fulfill({
      contentType: "application/json",
      body: JSON.stringify({
        server_time: "2026-07-16T12:00:00Z",
        result: {
          columns: ["ID", "ACTIVE", "TOTAL", "PAYLOAD"],
          rows: [[7, true, 10.5, { source: "smoke" }]],
          raw: [{ header: { schema: "ID INTEGER" } }, { row: { columns: [7, true, 10.5] } }],
        },
        rows: 1,
        bytes: 321,
        elapsed_ms: 12,
        truncated: true,
      }),
    });
  });

  await dialog.locator('textarea[name="sql"]').fill("SELECT * FROM ORDERS LIMIT 100;");
  await dialog.getByRole("button", { name: "Preview / run", exact: true }).click();
  await dialog.locator(".ksql-result-grid").waitFor({ state: "visible" });
  const gridValues = await dialog.locator(".ksql-result-grid tbody td").allTextContents();
  const summary = await dialog.locator("[data-result-summary]").textContent();

  await dialog.getByRole("button", { name: "Pretty JSON", exact: true }).click();
  const prettyJSONHighlighted = await dialog.locator(".ksql-result-json .json-key").count() > 0;
  await dialog.getByRole("button", { name: "Raw", exact: true }).click();
  const rawText = await dialog.locator(".ksql-result-json").textContent();
  const download = page.waitForEvent("download");
  await dialog.getByRole("button", { name: "Export", exact: true }).click();
  const suggestedFilename = (await download).suggestedFilename();
  await page.unroute("**/api/v1/ksqldb/pull-query");

  return {
    typedGrid: gridValues.join("|") === '7|true|10.5|{"source":"smoke"}',
    boundedSummary: summary?.includes("1 rows · 321 bytes · 12 ms · truncated") ?? false,
    prettyJSONHighlighted,
    rawResponse: rawText?.includes('"header"') && rawText.includes('"columns"'),
    exportJSON: /^ksqldb-result-\d+\.json$/.test(suggestedFilename),
  };
}

export async function checkKSQLDBPushResult(page, dialog) {
  let requests = 0;
  await page.route("**/api/v1/ksqldb/push-query", async (route) => {
    requests++;
    const request = route.request().postDataJSON();
    if (!request.sql.includes("EMIT CHANGES") || request.row_limit !== 100 || request.byte_limit !== 4194304) {
      throw new Error(`Unexpected push request: ${JSON.stringify(request)}`);
    }
    await new Promise((resolve) => setTimeout(resolve, requests === 1 ? 350 : 700));
    try {
      await route.fulfill({
        contentType: "text/event-stream",
        body: [
          'event: data\ndata: {"sequence":1,"row":false,"payload":{"columns":["ID","ACTIVE"]}}\n\n',
          'event: data\ndata: {"sequence":2,"row":true,"payload":{"row":{"columns":[7,true]}}}\n\n',
          'event: complete\ndata: {"rows":1,"bytes":96,"elapsed_ms":15,"truncated":false}\n\n',
        ].join(""),
      });
    } catch {
      // Stop aborts the browser request before this delayed fixture responds.
    }
  });

  const editor = dialog.locator('textarea[name="sql"]');
  await editor.fill("SELECT * FROM ORDERS EMIT CHANGES;");
  await dialog.getByRole("button", { name: "Preview / run", exact: true }).click();
  const pause = dialog.locator("[data-pause]");
  await pause.waitFor({ state: "visible" });
  await pause.click();
  await page.waitForTimeout(450);
  const pausedBeforeRead = await pause.textContent() === "Resume" && await dialog.locator(".ksql-stream-row").count() === 0;
  await pause.click();
  await dialog.getByText("1 rows · 96 bytes · 15 ms", { exact: true }).waitFor();
  const streamedJSON = await dialog.locator(".ksql-stream-row .json-key").count() > 0;

  await dialog.getByRole("button", { name: "Preview / run", exact: true }).click();
  const stop = dialog.locator("[data-stop]");
  await stop.waitFor({ state: "visible" });
  await stop.click();
  const stopped = await dialog.getByText("Stopped by operator", { exact: true }).isVisible()
    && await stop.isHidden();
  await page.waitForTimeout(750);
  await page.unroute("**/api/v1/ksqldb/push-query");
  return { pausedBeforeRead, streamedJSON, stopped, twoRequests: requests === 2 };
}
