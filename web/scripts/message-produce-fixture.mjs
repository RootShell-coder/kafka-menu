export async function checkMessageProduceEditor(page, openScreen) {
  await openScreen("Topics & Messages");
  const messages = page.locator("#screen-actions").getByRole("button", { name: "Messages", exact: true });
  if (await messages.isDisabled()) return { skipped: true };
  await messages.click();
  const produce = page.locator("#screen-actions").getByRole("button", { name: "Produce", exact: true });
  if (await produce.isDisabled()) return { skipped: true };
  const topic = await page.locator("#resource-select").inputValue();
  let previewRequest;
  const previewHandler = async (route) => {
    previewRequest = route.request().postDataJSON();
    const records = previewRequest.messages.map((message) => ({
      topic: message.topic, partition: message.partition, key_bytes: 0, value_bytes: 12,
      header_count: message.headers?.length ?? 0, value_schema_id: 41,
    }));
    await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ messages: previewRequest.messages, records }) });
  };
  await page.route("**/api/v1/messages/produce/preview", previewHandler);
  await produce.click();
  const dialog = page.locator("#message-produce-dialog");
  await dialog.waitFor({ state: "visible" });
  const defaultTimestamp = await dialog.locator("#message-produce-timestamp").inputValue();
  const timestampDefaulted = Number.isFinite(new Date(defaultTimestamp).getTime()) && Math.abs(Date.now() - new Date(defaultTimestamp).getTime()) < 120000;
  await dialog.locator("#message-produce-timestamp").fill("2026-07-16T12:34");
  const timestampEditable = await dialog.locator("#message-produce-timestamp").inputValue() === "2026-07-16T12:34";
  await dialog.locator("#message-produce-value").fill('{"id":1}');
  await dialog.locator("#message-produce-value-subject").fill(`${topic}-value`);
  await dialog.locator("#message-produce-value-version").fill("3");
  const submit = dialog.getByRole("button", { name: "Produce", exact: true });
  const disabledBeforePreview = await submit.isDisabled();
  await dialog.getByRole("button", { name: "Preview", exact: true }).click();
  await dialog.getByText("Preview valid for 1 record", { exact: true }).waitFor();
  await dialog.locator("#message-produce-confirm").fill(topic);
  const enabledAfterPreview = !await submit.isDisabled();
  const schemaApplied = previewRequest?.value_schema?.subject === `${topic}-value` && previewRequest?.value_schema?.version === 3;
  await dialog.locator("#message-produce-template-name").fill("smoke-template");
  await dialog.getByRole("button", { name: "Save", exact: true }).click();
  const templateSaved = await dialog.locator("#message-produce-template option", { hasText: "smoke-template" }).count() === 1;
  await dialog.locator("#message-produce-value").fill('{"id":2}');
  const invalidatedAfterEdit = await submit.isDisabled();
  await dialog.locator("#message-produce-template").selectOption("smoke-template");
  await dialog.getByRole("button", { name: "Load", exact: true }).click();
  const templateRestored = await dialog.locator("#message-produce-value").inputValue() === '{"id":1}';
  await dialog.getByRole("button", { name: "Delete", exact: true }).click();
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  await page.unroute("**/api/v1/messages/produce/preview", previewHandler);
  return { skipped: false, disabledBeforePreview, enabledAfterPreview, invalidatedAfterEdit, schemaApplied, templateSaved, templateRestored, timestampDefaulted, timestampEditable };
}
