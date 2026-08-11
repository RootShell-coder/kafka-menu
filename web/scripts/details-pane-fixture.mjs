export async function checkDetailsPanePreference(page, _viewportWidth, ensureSession) {
  const toggle = page.locator("#details-toggle");
  if (await page.locator("#app-shell").evaluate((element) => element.classList.contains("details-collapsed"))) {
    await toggle.getByText("Show details", { exact: true }).click();
  }
  const visibleAcrossWidths = await checkWidths(page, true);
  await toggle.getByText("Hide details", { exact: true }).click();
  const collapsed = await isCollapsed(page);
  const preferenceSaved = await page.evaluate(() => localStorage.getItem("kafkamenu.layout.details-collapsed") === "true");
  const compactUsesFullWidth = await checkWidths(page, false);
  await page.reload({ waitUntil: "domcontentloaded" });
  await ensureSession();
  await page.locator("#navigation .nav-button").first().waitFor({ state: "attached", timeout: 60000 });
  const restoredAfterReload = await isCollapsed(page);
  await page.locator("#details-toggle").getByText("Show details", { exact: true }).click();
  const expandedAgain = await page.locator("#app-shell").evaluate((element) =>
    !element.classList.contains("details-collapsed")
    && getComputedStyle(document.querySelector("#details-pane")).display !== "none"
    && localStorage.getItem("kafkamenu.layout.details-collapsed") === "false");
  return { collapsed, preferenceSaved, restoredAfterReload, expandedAgain, compactUsesFullWidth, visibleAcrossWidths, skipped: false };
}

async function checkWidths(page, visible) {
  const original = page.viewportSize();
  let result = true;
  for (const width of [1600, 1300, 1100, 800]) {
    await page.setViewportSize({ width, height: original?.height ?? 900 });
    result &&= await page.locator(".content-grid").evaluate((content, expected) => {
      const main = content.querySelector(".main-panel");
      const details = content.querySelector(".details-pane");
      if (!(main instanceof HTMLElement) || !(details instanceof HTMLElement)) return false;
      const paneVisible = getComputedStyle(details).display !== "none";
      const mainIsFullWidth = main.getBoundingClientRect().width >= content.getBoundingClientRect().width - 1;
      const compact = expected.width <= 900;
      const positionIsCorrect = getComputedStyle(details).position === (compact ? "fixed" : "static");
      const layoutIsCorrect = mainIsFullWidth === (!expected.visible || compact);
      const noPageOverflow = document.documentElement.scrollWidth <= document.documentElement.clientWidth + 1;
      return paneVisible === expected.visible && layoutIsCorrect && (!expected.visible || positionIsCorrect) && noPageOverflow;
    }, { visible, width });
  }
  if (original) await page.setViewportSize(original);
  return result;
}

async function isCollapsed(page) {
  return page.locator("#app-shell").evaluate((element) =>
    element.classList.contains("details-collapsed")
    && getComputedStyle(document.querySelector("#details-pane")).display === "none");
}
