import { openRootSmokePage } from "./focused-smoke-shell.mjs";

const { browser, page, openScreen } = await openRootSmokePage();
const failures = [];
const audited = [];

try {
  const navigation = await page.locator("#navigation .nav-button").allTextContents();
  for (const label of navigation) {
    await openScreen(label.trim());
    await page.waitForTimeout(60);
    const screen = await page.evaluate(() => {
      const counts = new Map();
      document.querySelectorAll("[id]").forEach((element) => counts.set(element.id, (counts.get(element.id) ?? 0) + 1));
      return {
        title: document.querySelector("#screen-title")?.textContent?.trim() ?? "",
        pageOverflow: document.documentElement.scrollWidth > document.documentElement.clientWidth + 1,
        duplicateIDs: [...counts].filter(([, count]) => count > 1).map(([id]) => id),
        main: document.querySelector("main")?.getBoundingClientRect().width ?? 0,
      };
    });
    if (!screen.title) failures.push(`${label}: missing screen title`);
    if (screen.pageOverflow) failures.push(`${label}: page overflows horizontally`);
    if (screen.duplicateIDs.length) failures.push(`${label}: duplicate IDs ${screen.duplicateIDs.join(", ")}`);
    if (screen.main <= 0) failures.push(`${label}: main content has no width`);
  }

  const staticIDs = await page.locator("dialog[id]").evaluateAll((dialogs) => dialogs.map((dialog) => dialog.id));
  for (const id of staticIDs) {
    const dialog = page.locator(`#${id}`);
    if (await dialog.isVisible()) continue;
    await dialog.evaluate((element) => element.showModal());
    await auditDialog(dialog, `static:${id}`);
    await dialog.evaluate((element) => element.close());
  }

  await openAndAudit("Audit", "Audit filters", "audit-filters");
  await openAndAudit("Clusters", "Platform endpoints", "platform-endpoints");
  await openAndAudit("Schema Registry", "Register schema", "schema-editor");
  await openAndAudit("ksqlDB", "SQL editor", "ksqldb-editor");
  await openAndAudit("Settings", "Message masking", "message-masking");
  await openScreen("Kafka Connect");
  await page.getByRole("button", { name: "Plugins", exact: true }).click();
  const install = page.getByRole("button", { name: "Install from ZIP", exact: true });
  if (await install.isVisible()) {
    await install.click();
    await auditDialog(page.locator("dialog[open]"), "plugin-install");
    await closeOpenDialog();
  }
  await page.getByRole("button", { name: "Search", exact: true }).click();
  await auditDialog(page.locator("dialog[open]"), "command-palette", { chrome: false });
  await closeOpenDialog();

  await openScreen("Clusters");
  const hideDetails = page.getByRole("button", { name: "Hide details", exact: true });
  if (await hideDetails.isVisible()) await hideDetails.click();
  await page.setViewportSize({ width: 760, height: 700 });
  await page.getByRole("button", { name: "Open navigation", exact: true }).click();
  await openScreen("Clusters");
  const endpoints = page.getByRole("button", { name: "Platform endpoints", exact: true });
  await endpoints.click();
  await auditDialog(page.locator("dialog[open]"), "platform-endpoints-narrow");
  await closeOpenDialog();

  if (failures.length) throw new Error(`UI consistency failures:\n- ${failures.join("\n- ")}`);
  console.log(JSON.stringify({ screens: navigation.length, dialogs: audited.length, audited }, null, 2));
} finally {
  await browser.close();
}

async function openAndAudit(screen, action, name) {
  await openScreen(screen);
  const button = page.getByRole("button", { name: action, exact: true });
  if (!await button.isVisible() || await button.isDisabled()) {
    failures.push(`${name}: action is unavailable`);
    return;
  }
  await button.click();
  const dialog = page.locator("dialog[open]");
  await dialog.waitFor({ state: "visible" });
  await auditDialog(dialog, name);
  await closeOpenDialog();
}

async function closeOpenDialog() {
  const dialog = page.locator("dialog[open]");
  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "hidden" });
}

async function auditDialog(dialog, name, options = { chrome: true }) {
  await dialog.waitFor({ state: "visible" });
  await page.waitForTimeout(20);
  const result = await dialog.evaluate((element, chrome) => {
    const counts = new Map();
    document.querySelectorAll("[id]").forEach((item) => counts.set(item.id, (counts.get(item.id) ?? 0) + 1));
    const rect = element.getBoundingClientRect();
    const labelledBy = element.getAttribute("aria-labelledby");
    const labelValid = Boolean(element.getAttribute("aria-label") || (labelledBy && document.getElementById(labelledBy)));
    const surface = element.querySelector(":scope > form > h2, :scope > form > header, :scope > section > header");
    const actions = element.querySelector(":scope > form > .dialog-actions");
    const surfaceRect = surface?.getBoundingClientRect();
    const actionsRect = actions?.getBoundingClientRect();
    const surfaceContainer = surface?.parentElement;
    const actionsContainer = actions?.parentElement;
    const surfaceContainerRect = surfaceContainer?.getBoundingClientRect();
    const actionsContainerRect = actionsContainer?.getBoundingClientRect();
    const clippedControls = [...element.querySelectorAll("button, input, select, textarea")].filter((control) => {
      if (!(control instanceof HTMLElement) || !control.getClientRects().length) return false;
      const controlRect = control.getBoundingClientRect();
      return controlRect.left < rect.left - 1 || controlRect.right > rect.right + 1;
    }).map((control) => `${control.tagName.toLowerCase()}#${control.id || control.textContent?.trim() || "?"}`);
    const unnamedControls = [...element.querySelectorAll("input, select, textarea, button")].filter((control) => {
      if (!(control instanceof HTMLElement) || control.hidden || control.getAttribute("type") === "hidden") return false;
      if (control instanceof HTMLInputElement && control.labels?.length) return false;
      if (control instanceof HTMLSelectElement && control.labels?.length) return false;
      if (control instanceof HTMLTextAreaElement && control.labels?.length) return false;
      const text = control.textContent?.trim();
      return !text && !control.getAttribute("aria-label") && !control.getAttribute("aria-labelledby") && !control.getAttribute("title");
    }).map((control) => `${control.tagName.toLowerCase()}#${control.id || "?"}`);
    return {
      labelValid,
      rect: { left: rect.left, right: rect.right, top: rect.top, bottom: rect.bottom },
      viewport: { width: innerWidth, height: innerHeight },
      horizontalOverflow: element.scrollWidth > element.clientWidth + 1,
      surfaceGap: surfaceRect && surfaceContainer && surfaceContainerRect ? {
        left: Math.round(surfaceRect.left - surfaceContainerRect.left),
        right: Math.round(surfaceContainerRect.left + surfaceContainer.clientWidth - surfaceRect.right),
      } : null,
      actionsGap: actionsRect && actionsContainer && actionsContainerRect
        ? Math.round(actionsContainerRect.left + actionsContainer.clientWidth - actionsRect.right)
        : null,
      unnamedControls,
      clippedControls,
      nestedForms: element.querySelectorAll("form form").length,
      duplicateIDs: [...counts].filter(([, count]) => count > 1).map(([id]) => id),
      chrome,
    };
  }, options.chrome);
  audited.push({ name, ...result });
  if (!result.labelValid) failures.push(`${name}: dialog has no accessible name`);
  if (result.rect.left < -1 || result.rect.right > result.viewport.width + 1 || result.rect.top < -1 || result.rect.bottom > result.viewport.height + 1) failures.push(`${name}: dialog leaves the viewport`);
  if (result.horizontalOverflow) failures.push(`${name}: dialog surface overflows horizontally`);
  if (result.nestedForms) failures.push(`${name}: contains nested forms`);
  if (result.duplicateIDs.length) failures.push(`${name}: duplicate IDs ${result.duplicateIDs.join(", ")}`);
  if (result.unnamedControls.length) failures.push(`${name}: unnamed controls ${result.unnamedControls.join(", ")}`);
  if (result.clippedControls.length) failures.push(`${name}: horizontally clipped controls ${result.clippedControls.join(", ")}`);
  if (result.chrome && !result.surfaceGap) failures.push(`${name}: missing shared header surface`);
  if (result.chrome && result.surfaceGap && (Math.abs(result.surfaceGap.left) > 2 || Math.abs(result.surfaceGap.right) > 2)) failures.push(`${name}: header surface gaps ${JSON.stringify(result.surfaceGap)}`);
  if (result.actionsGap !== null && Math.abs(result.actionsGap) > 2) failures.push(`${name}: action surface right gap ${result.actionsGap}px`);
}
