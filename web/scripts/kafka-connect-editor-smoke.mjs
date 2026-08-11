import path from "node:path";

export async function checkKafkaConnectEditor(page, openScreen, outputDir, actions) {
  await openScreen("Kafka Connect");
  await page.getByRole("button", { name: "Create connector", exact: true }).click();
  const dialog = page.locator("dialog[open]");
  await dialog.locator('select[name="plugin"]').selectOption({ index: 1 });
  await dialog.locator("[data-definitions] .connect-field-group").first().waitFor({ state: "attached", timeout: 30000 });
  await dialog.getByRole("button", { name: "Add property", exact: true }).click();
  const advancedJSONCollapsed = await dialog.locator("details.connect-json-import").evaluate((details) => !(details instanceof HTMLDetailsElement) || !details.open);
  await dialog.locator("[data-property-key]").last().fill("database.password");
  await dialog.locator("[data-property-value]").last().fill("must-not-export");
  await dialog.locator("details.connect-json-import summary").click();
  await dialog.getByRole("button", { name: "Export sanitized JSON", exact: true }).click();
  const exportedJSON = await dialog.locator('textarea[name="json-import"]').inputValue();
  const result = {
    actions,
    commonStyle: await dialog.evaluate((node) => node.classList.contains("editor-dialog") && getComputedStyle(node).padding === "0px"),
    pluginSelector: await dialog.locator('select[name="plugin"]').isVisible(),
    pluginOptions: await dialog.locator('select[name="plugin"] option').count(),
    tasksField: await dialog.locator('input[name="tasks-max"]').isVisible(),
    typedPluginFields: await dialog.locator("[data-definitions] [data-config-key]").count(),
    propertyRows: await dialog.locator("[data-property-row]").count(),
    jsonOnlyEditorCount: await dialog.locator('textarea[name="config"]').count(),
    advancedJSONCollapsed,
    sanitizedJSONExport: exportedJSON.includes('"connector.class"') && !exportedJSON.includes("must-not-export") && !exportedJSON.includes("database.password"),
    validation: await dialog.getByRole("button", { name: "Validate", exact: true }).isVisible(),
    confirmation: await dialog.locator('input[name="confirmation"]').isVisible(),
  };
  await page.screenshot({ path: path.join(outputDir, "kafka-connect-create-dialog.png"), fullPage: false });
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  return result;
}
