export async function checkMessageMasking(page, openScreen) {
  await openScreen("Settings");
  const action = page.locator("#screen-actions").getByRole("button", { name: "Message masking", exact: true });
  if (await action.isDisabled()) return { formFirst: false, previewRequired: false, confirmationRequired: false, skipped: true };
  await action.click();
  const dialog = page.getByRole("dialog", { name: "Message data masking" });
  await dialog.waitFor({ state: "visible" });
  const formFirst = await dialog.locator("#message-masking-mode").isVisible()
    && await dialog.locator("#message-masking-replacement").isVisible()
    && await dialog.getByRole("button", { name: "Add rule", exact: true }).isVisible()
    && await dialog.getByText("Complete configuration", { exact: false }).count() === 0;

  await dialog.getByRole("button", { name: "Add rule", exact: true }).click();
  const rule = dialog.locator(".message-masking-rule").last();
  await rule.getByLabel("Topic regex").fill("^smoke\\.");
  await rule.getByLabel("JSON paths, one per line").fill("profile.email\ncontacts.value");
  const save = dialog.getByRole("button", { name: "Save masking policy", exact: true });
  const disabledBeforePreview = await save.isDisabled();
  await dialog.getByRole("button", { name: "Preview", exact: true }).click();
  const disabledBeforeConfirmation = await save.isDisabled();
  await dialog.locator("#message-masking-confirmation").fill("UPDATE MESSAGE MASKING");
  const enabledAfterConfirmation = !await save.isDisabled();
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  return {
    formFirst,
    previewRequired: disabledBeforePreview && disabledBeforeConfirmation,
    confirmationRequired: enabledAfterConfirmation,
    skipped: false,
  };
}
