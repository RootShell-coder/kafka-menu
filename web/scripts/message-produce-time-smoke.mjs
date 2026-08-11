import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
try {
  await openScreen("Topics & Messages");
  const messages = page.locator("#screen-actions").getByRole("button", { name: "Messages", exact: true });
  await messages.click();
  const produce = page.locator("#screen-actions").getByRole("button", { name: "Produce", exact: true });
  await produce.waitFor({ state: "visible" });
  await produce.click();
  const timestamp = page.locator("#message-produce-timestamp");
  const defaultValue = await timestamp.inputValue();
  const timestampDefaulted = Number.isFinite(new Date(defaultValue).getTime()) && Math.abs(Date.now() - new Date(defaultValue).getTime()) < 120000;
  await timestamp.fill("2026-07-16T12:34");
  const timestampEditable = await timestamp.inputValue() === "2026-07-16T12:34";
  const result = { defaultValue, timestampDefaulted, timestampEditable };
  if (!timestampDefaulted || !timestampEditable) throw new Error(`Produce timestamp check failed: ${JSON.stringify(result)}`);
  await page.locator("#message-produce-dialog").getByRole("button", { name: "Cancel", exact: true }).click();
  console.log(JSON.stringify(result));
} finally {
  await browser.close();
}
