export async function checkKSQLDBCreateWizard(page, editorDialog) {
  await editorDialog.getByRole("button", { name: "Create stream/table", exact: true }).click();
  const wizard = page.locator("dialog.ksql-create-wizard-dialog[open]");
  await wizard.waitFor({ state: "visible" });
  await wizard.locator('[name="kind"]').selectOption("TABLE");
  await wizard.locator('[name="name"]').fill("ORDERS_BY_ID");
  await wizard.locator('[name="topic"]').fill("orders.by-id");
  await wizard.locator('[name="columns"]').fill("ID VARCHAR\nTOTAL DECIMAL(12,2)\nEVENT_TS BIGINT");
  await wizard.locator('[name="value-format"]').selectOption("AVRO");
  await wizard.locator('[name="key-format"]').selectOption("JSON");
  await wizard.locator('[name="partitions"]').fill("6");
  await wizard.locator('[name="replicas"]').fill("3");
  await wizard.locator('[name="timestamp"]').fill("EVENT_TS");
  await wizard.locator('[name="timestamp-format"]').fill("yyyy-MM-dd HH:mm:ss");
  const preview = await wizard.locator("[data-sql-preview]").textContent();
  const expectedParts = [
    "CREATE TABLE ORDERS_BY_ID", "TOTAL DECIMAL(12,2)", "KAFKA_TOPIC='orders.by-id'", "VALUE_FORMAT='AVRO'",
    "KEY_FORMAT='JSON'", "PARTITIONS=6", "REPLICAS=3", "TIMESTAMP='EVENT_TS'", "TIMESTAMP_FORMAT='yyyy-MM-dd HH:mm:ss'",
  ];
  const ordinaryFields = await wizard.locator("textarea, input, select").count() === 10
    && await wizard.locator('textarea[name="json"], textarea[name="config"]').count() === 0;
  const previewComplete = expectedParts.every((part) => preview?.includes(part));
  await wizard.getByRole("button", { name: "Use in editor", exact: true }).click();
  await wizard.waitFor({ state: "detached" });
  const inserted = await editorDialog.locator('textarea[name="sql"]').inputValue();
  return { ordinaryFields, previewComplete, inserted: inserted === preview };
}
