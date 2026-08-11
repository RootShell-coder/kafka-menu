export async function checkAccessWorkspace(page, navigationLabels, openScreen) {
  await openScreen("Users");
  const workspace = page.locator("#users-workspace-toolbar");
  const directoryControls = await workspace.getByRole("button").allTextContents();
  const directorySelects = await workspace.locator("select").evaluateAll((selects) => selects.map((select) => select.getAttribute("aria-label")));
  const noBulkSelection = await page.locator("#topics-body input[type='checkbox'].user-bulk-select").count() === 0;
  await workspace.getByRole("button", { name: "Roles & groups", exact: true }).click();
  await workspace.getByRole("button", { name: "Role sets", exact: true }).click();
  await workspace.getByRole("button", { name: "Create role set", exact: true }).click();
  const dialog = page.locator("#group-editor-dialog");
  await dialog.waitFor({ state: "visible", timeout: 30000 });
  const result = {
    onlyUsersNavigation: !navigationLabels.includes("Groups") && !navigationLabels.includes("Roles"),
    individualUserActionsOnly: noBulkSelection && !directoryControls.some((label) => /bulk|select page|clear selected/i.test(label)),
    conciseDirectoryFilters: !directorySelects.includes("Status") && !directorySelects.includes("Last seen"),
    rolesAndGroupsMode: await workspace.getByRole("button", { name: "Roles & groups", exact: true }).isVisible(),
    toolbarInActionBar: await workspace.evaluate((toolbar) => toolbar.parentElement?.id === "screen-actions"),
    workspaceBeforeTable: await workspace.evaluate((toolbar) => Boolean(toolbar.compareDocumentPosition(document.querySelector(".table-toolbar")) & Node.DOCUMENT_POSITION_FOLLOWING)),
    managementActionsInWorkspace: await workspace.getByRole("button", { name: "Create role set", exact: true }).isVisible(),
    detailsInformationOnly: await page.locator("#details-actions").evaluate((actions) => actions.childElementCount === 0),
    roleBindingsVisible: await page.locator("#group-editor-roles").isVisible(),
    legacyCapabilityEditorCount: await page.locator("#group-editor-capabilities").count(),
    legacyCapabilityTextCount: await dialog.getByText("Legacy direct capabilities", { exact: true }).count(),
  };
  await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
  return result;
}
